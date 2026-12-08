"""Small ClickHouse transport for the reproducible model checks.

The default backend is the real embedded ClickHouse engine shipped by chDB.
Set CH_URL (and optionally CH_USER / CH_PASSWORD) to use a ClickHouse HTTP
server instead. Every instance owns a newly created, uniquely named database.
This module does not translate SQL from another database dialect.
"""
from __future__ import annotations

import base64
import importlib.metadata
import json
import math
import os
import platform
import re
import sys
import tempfile
import threading
import urllib.parse
import urllib.request
import uuid
from collections.abc import Iterable, Mapping
from typing import Any


SETTINGS = {
    "output_format_json_quote_64bit_integers": 0,
    "join_use_nulls": 1,
    "max_threads": 2,
}
_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_LOCK = threading.RLock()
_EMBEDDED: dict[str, Any] | None = None


def sql_identifier(value: str) -> str:
    """Quote a table/column identifier, allowing an explicit database prefix."""
    parts = value.split(".")
    if not parts or any(not _IDENTIFIER.fullmatch(part) for part in parts):
        raise ValueError("invalid SQL identifier")
    return ".".join("`" + part + "`" for part in parts)


def sql_literal(value: Any) -> str:
    """Render a supported value as a ClickHouse SQL literal (never SQL code)."""
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return "1" if value else "0"
    if isinstance(value, int):
        if -(2**63) <= value < 2**63:
            return "toInt64('" + str(value) + "')"
        if 0 <= value < 2**64:
            return "toUInt64('" + str(value) + "')"
        raise ValueError("integer SQL literal is outside supported 64-bit range")
    if isinstance(value, float):
        if not math.isfinite(value):
            raise ValueError("nonfinite SQL literal")
        return repr(value)
    if isinstance(value, str):
        value = (value.replace("\\", "\\\\").replace("'", "\\'")
                 .replace("\0", "\\0").replace("\n", "\\n")
                 .replace("\r", "\\r").replace("\t", "\\t"))
        return "'" + value + "'"
    raise TypeError("SQL literal must be a string, number, boolean, or None")


class CHRuntime:
    """A private test database backed by ClickHouse, with explicit cleanup.

    Embedded instances share one engine per Python process but use different
    databases. A process-wide lock makes USE + query atomic. No pre-existing
    database is reused or dropped. SQL inputs to query() omit FORMAT clauses;
    JSONEachRow preserves NULL and uses numeric JSON for 64-bit integers.
    """

    def __init__(self, label: str = "checks"):
        global _EMBEDDED
        safe_label = re.sub(r"[^A-Za-z0-9_]", "_", label)[:24] or "checks"
        self.database = "dvcheck_" + safe_label + "_" + uuid.uuid4().hex
        self.url = os.environ.get("CH_URL", "").strip()
        self.mode = "http-server" if self.url else "chdb-embedded"
        self.ddl_statements: list[str] = []
        self._closed = False
        self._created = False
        self._session = None
        self._timeout = float(os.environ.get("CH_TIMEOUT", "60"))
        if self.url:
            if urllib.parse.urlsplit(self.url).scheme not in ("http", "https"):
                raise ValueError("CH_URL must be an HTTP(S) endpoint")
        else:
            with _LOCK:
                if _EMBEDDED is None:
                    try:
                        from chdb import session
                    except ImportError as error:
                        raise RuntimeError(
                            "Install model_validation/requirements.txt in the active "
                            "Python environment, or set CH_URL for ClickHouse HTTP."
                        ) from error
                    directory = tempfile.TemporaryDirectory(prefix="dv_chdb_")
                    try:
                        engine = session.Session(directory.name + "?max_threads=2")
                        engine.query("SET " + ", ".join(f"{k}={v}" for k, v in SETTINGS.items()))
                    except Exception:
                        directory.cleanup()
                        raise
                    _EMBEDDED = {"session": engine, "directory": directory, "users": 0}
                _EMBEDDED["users"] += 1
                self._session = _EMBEDDED["session"]
        try:
            self._run("CREATE DATABASE " + sql_identifier(self.database), "CSV", False)
            self._created = True
        except Exception:
            self.close()
            raise

    def _http(self, sql: str, fmt: str, use_database: bool) -> str:
        split = urllib.parse.urlsplit(self.url)
        params = dict(urllib.parse.parse_qsl(split.query))
        params.update({key: str(value) for key, value in SETTINGS.items()})
        params["default_format"] = fmt
        params["wait_end_of_query"] = "1"
        if use_database:
            params["database"] = self.database
        else:
            params.pop("database", None)
        url = urllib.parse.urlunsplit((split.scheme, split.netloc, split.path or "/",
                                     urllib.parse.urlencode(params), split.fragment))
        headers = {"Content-Type": "text/plain; charset=utf-8"}
        user, password = os.environ.get("CH_USER", "default"), os.environ.get("CH_PASSWORD", "")
        encoded = base64.b64encode((user + ":" + password).encode()).decode("ascii")
        headers["Authorization"] = "Basic " + encoded
        request = urllib.request.Request(url, data=sql.encode("utf-8"), headers=headers, method="POST")
        with urllib.request.urlopen(request, timeout=self._timeout) as response:
            return response.read().decode("utf-8")

    def _run(self, sql: str, fmt: str = "CSV", use_database: bool = True) -> str:
        if self._closed:
            raise RuntimeError("ClickHouse test database is closed")
        sql = sql.strip().rstrip(";")
        if not sql:
            return ""
        if self.mode == "http-server":
            return self._http(sql, fmt, use_database)
        with _LOCK:
            if use_database:
                self._session.query("USE " + sql_identifier(self.database))
            return str(self._session.query(sql, fmt))

    def execute(self, sql: str) -> None:
        self._run(sql)
        # Keep the actual statement, including caller comments, for evidence.
        uncommented = re.sub(r"(?m)^\s*--.*$", "", sql).lstrip()
        if re.match(r"(?is)^(CREATE|ALTER)\b", uncommented):
            self.ddl_statements.append(sql.strip())

    def query(self, sql: str) -> list[dict[str, Any]]:
        result = self._run(sql, "JSONEachRow")
        return [json.loads(line) for line in result.splitlines() if line.strip()]

    def scalar(self, sql: str) -> Any:
        rows = self.query(sql)
        return next(iter(rows[0].values())) if rows else None

    def insert(self, table: str, columns: Iterable[str], rows: Iterable[Any]) -> None:
        names = list(columns)
        if not names or len(set(names)) != len(names):
            raise ValueError("insert columns must be nonempty and distinct")
        encoded_rows = []
        for row in rows:
            if isinstance(row, Mapping):
                if set(row) != set(names):
                    raise ValueError("insert mapping does not match its columns")
                values = [row[name] for name in names]
            else:
                values = list(row)
                if len(values) != len(names):
                    raise ValueError("insert row length does not match its columns")
            encoded_rows.append(json.dumps(values, ensure_ascii=False, allow_nan=False, separators=(",", ":")))
        if not encoded_rows:
            return
        sql = ("INSERT INTO " + sql_identifier(table) + " (" +
               ", ".join(sql_identifier(name) for name in names) + ") FORMAT JSONCompactEachRow\n" +
               "\n".join(encoded_rows))
        self._run(sql)

    def environment(self, include_tables: bool = False) -> dict[str, Any]:
        wanted = ",".join(sql_literal(key) for key in SETTINGS)
        actual = self.query("SELECT name, value FROM system.settings WHERE name IN (" + wanted + ") ORDER BY name")
        report: dict[str, Any] = {
            "mode": self.mode,
            "engine_version": self.scalar("SELECT version()"),
            "python_version": platform.python_version(),
            "platform": platform.platform(),
            "architecture": platform.machine(),
            "settings": {row["name"]: row["value"] for row in actual},
            "package_versions": {},
        }
        if self.mode == "chdb-embedded":
            report["package_versions"] = {
                name: importlib.metadata.version(name)
                for name in ("chdb", "chdb-core", "pyarrow", "pandas", "numpy")
            }
        if include_tables:
            report["database"] = self.database
            report["tables"] = self.query(
                "SELECT name, engine, create_table_query FROM system.tables "
                "WHERE database=" + sql_literal(self.database) + " ORDER BY name")
            report["executed_ddl"] = list(self.ddl_statements)
        return report

    def close(self) -> None:
        global _EMBEDDED
        if self._closed:
            return
        try:
            if self._created:
                self._run("DROP DATABASE " + sql_identifier(self.database) + " SYNC", "CSV", False)
        finally:
            self._closed = True
            if self.mode == "chdb-embedded" and self._session is not None:
                with _LOCK:
                    _EMBEDDED["users"] -= 1
                    if not _EMBEDDED["users"]:
                        engine, directory = _EMBEDDED["session"], _EMBEDDED["directory"]
                        _EMBEDDED = None
                        try:
                            engine.close()
                        finally:
                            directory.cleanup()

    def __enter__(self) -> "CHRuntime":
        return self

    def __exit__(self, *_: Any) -> None:
        self.close()


def runtime_environment() -> dict[str, Any]:
    with CHRuntime(label="environment") as database:
        return database.environment()


if __name__ == "__main__":
    print(json.dumps(runtime_environment(), ensure_ascii=False, indent=2))
