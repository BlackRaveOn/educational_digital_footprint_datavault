#!/usr/bin/env python3
"""Collect paired SELECT results with clickhouse-client in read-only mode.

One execution per selected query is a correctness diagnostic, not a replacement
for the paper's repeated performance experiment. No schema creation, writes,
ETL, identity mapping, equivalence verdict or automatic performance comparison
is performed. --validate-only does not connect to a server.
"""

import argparse
import datetime as dt
import hashlib
import json
import pathlib
import re
import shutil
import subprocess
import sys
import time

REPOSITORY = pathlib.Path(__file__).resolve().parents[1]
SQL_FILES = {
    "data_vault": REPOSITORY / "benchmark_queries" / "data_vault_based_queries.sql",
    "normalized": REPOSITORY / "benchmark_queries" / "normalized_baseline_queries.sql",
}
QUERY_IDS = tuple("Q%02d" % n for n in range(1, 10))
PARAMETER_PATTERN = re.compile(r"\{([A-Za-z_][A-Za-z_0-9]*):(UInt64|UInt32|Date|String)\}")


def sha256(data):
    return hashlib.sha256(data).hexdigest()


def json_bytes(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")


def write_json(path, value):
    temporary = path.with_name(path.name + ".tmp")
    temporary.write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    temporary.replace(path)


def load_queries(path):
    text = path.read_text(encoding="utf-8")
    headers = list(re.finditer(r"(?m)^-- (Q\d{2})\.([^\n]*)$", text))
    found = {}
    for index, match in enumerate(headers):
        query_id = match.group(1)
        if query_id in found:
            raise ValueError("Duplicate query header in %s: %s" % (path.name, query_id))
        end = headers[index + 1].start() if index + 1 < len(headers) else len(text)
        segment = text[match.end():end]
        # The supplied templates have only full-line SQL comments and one statement.
        sql = "\n".join(line for line in segment.splitlines() if not line.lstrip().startswith("--")).strip()
        if not re.match(r"^(WITH|SELECT)\b", sql, flags=re.IGNORECASE):
            raise ValueError("Expected a SELECT/WITH query in %s %s" % (path.name, query_id))
        if sql.count(";") != 1 or not sql.endswith(";"):
            raise ValueError("Expected one semicolon-terminated statement in %s %s" % (path.name, query_id))
        parameters = dict(PARAMETER_PATTERN.findall(sql))
        if "{" in PARAMETER_PATTERN.sub("", sql) or "}" in PARAMETER_PATTERN.sub("", sql):
            raise ValueError("Unsupported parameter syntax in %s %s" % (path.name, query_id))
        found[query_id] = {"title": match.group(2).strip(), "sql": sql, "parameter_types": parameters}
    if set(found) != set(QUERY_IDS):
        raise ValueError("Expected exactly Q01-Q09 in " + path.name)
    return found


def typed_value(name, kind, value):
    if value is None:
        raise ValueError("Fill in parameter %s (%s); null is a placeholder, not a value" % (name, kind))
    if kind in ("UInt64", "UInt32"):
        bits = int(kind[4:])
        if isinstance(value, bool) or not isinstance(value, int) or not 0 <= value < 2 ** bits:
            raise ValueError("%s must be an integer in the %s range" % (name, kind))
        return str(value)
    if kind == "Date":
        if not isinstance(value, str) or not re.fullmatch(r"\d{4}-\d{2}-\d{2}", value):
            raise ValueError(name + " must be a YYYY-MM-DD string")
        parsed = dt.date.fromisoformat(value)
        if not dt.date(1970, 1, 1) <= parsed <= dt.date(2149, 6, 6):
            raise ValueError(name + " is outside the ClickHouse Date range")
        return value
    if kind == "String":
        if not isinstance(value, str) or "\x00" in value:
            raise ValueError(name + " must be a string without NUL")
        return value
    raise ValueError("Unsupported parameter type " + kind)


def prepare_plan(config):
    query_ids = config.get("query_ids", list(QUERY_IDS))
    if not isinstance(query_ids, list) or not query_ids or any(not isinstance(q, str) or q not in QUERY_IDS for q in query_ids) or len(query_ids) != len(set(query_ids)):
        raise ValueError("query_ids must be a nonempty list of distinct Q01-Q09 identifiers")
    timeout = config.get("timeout_seconds", 120)
    if isinstance(timeout, bool) or not isinstance(timeout, (int, float)) or not 0 < timeout <= 86400:
        raise ValueError("timeout_seconds must be a positive number no greater than 86400")
    parameters = config.get("parameters")
    if not isinstance(parameters, dict):
        raise ValueError("parameters must contain common, data_vault and normalized objects")
    common = parameters.get("common", {})
    if not isinstance(common, dict):
        raise ValueError("parameters.common must be an object")
    if set(common) - {"start_date", "end_date", "cohort", "top_n"}:
        raise ValueError("Unknown keys in parameters.common")
    permitted_local_keys = {
        "data_vault": {"person_hk", "project_hk"},
        "normalized": {"person_id", "project_id"},
    }
    templates = {name: load_queries(path) for name, path in SQL_FILES.items()}
    plan = []
    for query_id in query_ids:
        for variant in SQL_FILES:
            local = parameters.get(variant, {})
            if not isinstance(local, dict):
                raise ValueError("parameters.%s must be an object" % variant)
            if set(local) - permitted_local_keys[variant]:
                raise ValueError("Unknown or shared parameter in parameters.%s; dates, cohort and top_n must be shared" % variant)
            values = dict(common)
            values.update(local)
            template = templates[variant][query_id]
            typed = {name: typed_value(name, kind, values.get(name)) for name, kind in template["parameter_types"].items()}
            if "start_date" in typed and "end_date" in typed and typed["start_date"] > typed["end_date"]:
                raise ValueError("start_date must not exceed end_date")
            plan.append({"query_id": query_id, "variant": variant, "title": template["title"], "sql": template["sql"], "parameter_types": template["parameter_types"], "parameters": typed})
    return plan, timeout


def invoke(client, client_config, sql, parameters, timeout):
    command = [client]
    if client_config:
        command.append("--config-file=" + str(client_config))
    command.extend(["--readonly=1", "--format=JSON", "--query", sql])
    command.extend("--param_%s=%s" % (name, value) for name, value in sorted(parameters.items()))
    began = time.perf_counter()
    try:
        result = subprocess.run(command, stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=timeout, check=False)
        return {"return_code": result.returncode, "timed_out": False, "client_wall_seconds": time.perf_counter() - began, "stdout": result.stdout, "stderr": result.stderr}
    except subprocess.TimeoutExpired as exc:
        return {"return_code": None, "timed_out": True, "client_wall_seconds": time.perf_counter() - began, "stdout": exc.stdout or b"", "stderr": exc.stderr or b""}
    except OSError as exc:
        return {"return_code": None, "timed_out": False, "client_wall_seconds": time.perf_counter() - began, "stdout": b"", "stderr": str(exc).encode("utf-8")}


def save_result(output, stem, execution):
    stdout = execution.pop("stdout")
    stderr = execution.pop("stderr")
    (output / (stem + ".stdout.txt")).write_bytes(stdout)
    (output / (stem + ".stderr.txt")).write_bytes(stderr)
    record = dict(execution)
    record.update({"stdout_file": stem + ".stdout.txt", "stderr_file": stem + ".stderr.txt", "stdout_sha256": sha256(stdout), "stderr_sha256": sha256(stderr)})
    if execution["return_code"] != 0 or execution["timed_out"]:
        record["status"] = "error"
        return record
    try:
        parsed = json.loads(stdout)
        data = parsed["data"]
        if not isinstance(data, list):
            raise ValueError("JSON data is not a row array")
    except (ValueError, KeyError, TypeError) as exc:
        record.update({"status": "parse_error", "parse_error": str(exc)})
        return record
    write_json(output / (stem + ".rows.json"), data)
    record.update({
        "status": "ok",
        "row_count": len(data),
        "rows_file": stem + ".rows.json",
        "ordered_rows_sha256": sha256(json_bytes(data)),
        "row_multiset_sha256": sha256(b"\n".join(sorted(json_bytes(row) for row in data))),
        "column_metadata": parsed.get("meta"),
        "server_statistics": parsed.get("statistics"),
    })
    return record


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=pathlib.Path, required=True, help="JSON configuration; use config.example.json as a template")
    parser.add_argument("--output", type=pathlib.Path, help="New output directory; an existing directory is refused")
    parser.add_argument("--client", default="clickhouse-client", help="Path to clickhouse-client")
    parser.add_argument("--client-config", type=pathlib.Path, help="Existing clickhouse-client connection configuration (not copied into output)")
    parser.add_argument("--validate-only", action="store_true", help="Check templates and typed parameters only; do not execute a client or connect")
    args = parser.parse_args()
    try:
        config = json.loads(args.config.read_text(encoding="utf-8"))
        if not isinstance(config, dict):
            raise ValueError("Configuration root must be an object")
        plan, timeout = prepare_plan(config)
    except (OSError, ValueError) as exc:
        parser.error(str(exc))
    if args.validate_only:
        print(json.dumps({"status": "configuration_and_templates_valid", "clickhouse_executed": False, "query_count": len(plan), "queries": [{"query_id": item["query_id"], "variant": item["variant"], "parameter_types": item["parameter_types"], "sql_sha256": sha256(item["sql"].encode("utf-8"))} for item in plan]}, ensure_ascii=False, indent=2))
        return 0
    if args.output is None:
        parser.error("--output is required unless --validate-only is used")
    client = shutil.which(args.client)
    if client is None:
        parser.error("clickhouse-client executable not found; no server query was executed")
    if args.client_config is not None and not args.client_config.is_file():
        parser.error("--client-config must refer to an existing file")
    try:
        args.output.mkdir(parents=True, exist_ok=False)
    except OSError as exc:
        parser.error("Cannot create a new output directory: " + str(exc))
    manifest = {
        "started_at_utc": dt.datetime.now(dt.timezone.utc).isoformat(),
        "purpose": "one-run result collection; no paired-equivalence verdict or benchmark inference",
        "readonly_requested": 1,
        "repetitions_per_query": 1,
        "identity_mapping_applied": False,
        "parameters_contain_cohort_and_internal_ids": True,
        "source_files": {variant: {"relative_path": str(path.relative_to(REPOSITORY)), "sha256": sha256(path.read_bytes())} for variant, path in SQL_FILES.items()},
        "metadata": {},
        "results": [],
    }
    metadata_queries = {
        "server_version": "SELECT version() AS version, timezone() AS timezone;",
        "server_settings": "SELECT name, value, changed FROM system.settings WHERE name IN ('readonly','max_threads','max_memory_usage','join_use_nulls','join_default_strictness','prefer_column_name_to_alias','use_query_cache','final','allow_experimental_analyzer','enable_analyzer','count_distinct_implementation') ORDER BY name;",
    }
    for name, sql in metadata_queries.items():
        record = save_result(args.output, name, invoke(client, args.client_config, sql, {}, timeout))
        manifest["metadata"][name] = record
        write_json(args.output / "manifest.json", manifest)
    for item in plan:
        stem = item["query_id"] + "-" + item["variant"]
        (args.output / (stem + ".sql")).write_text(item["sql"] + "\n", encoding="utf-8")
        record = save_result(args.output, stem, invoke(client, args.client_config, item["sql"], item["parameters"], timeout))
        record.update({key: value for key, value in item.items() if key != "sql"})
        record.update({"sql_file": stem + ".sql", "sql_sha256": sha256(item["sql"].encode("utf-8"))})
        manifest["results"].append(record)
        write_json(args.output / "manifest.json", manifest)
        print("%s: %s%s" % (stem, record["status"], ", rows=" + str(record["row_count"]) if "row_count" in record else ""))
    manifest["completed_at_utc"] = dt.datetime.now(dt.timezone.utc).isoformat()
    manifest["all_queries_succeeded"] = all(row["status"] == "ok" for row in manifest["results"])
    manifest["metadata_complete"] = all(row["status"] == "ok" for row in manifest["metadata"].values())
    write_json(args.output / "manifest.json", manifest)
    print("Results saved to " + str(args.output.resolve()))
    return 0 if manifest["all_queries_succeeded"] and manifest["metadata_complete"] else 1


if __name__ == "__main__":
    sys.exit(main())
