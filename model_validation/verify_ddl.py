"""Execute every supplied application DDL on the selected ClickHouse backend.

Only the database namespace is changed to a private test database. Original
column types, engines, sorting keys, and per-table settings remain unchanged.
This verifies schema creation and small synthetic storage probes, not the ETL
or the previously reported analytical measurements.
"""
from __future__ import annotations

import argparse
from collections import Counter
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import re
import sys

from ch_runtime import CHRuntime, sql_literal


ROOT = Path(__file__).resolve().parents[1]


def sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def split_statements(sql: str) -> list[str]:
    """Split SQL while respecting strings and line/block comments."""
    statements, start, index = [], 0, 0
    quote = None
    line_comment = block_comment = False
    while index < len(sql):
        char = sql[index]
        following = sql[index:index + 2]
        if line_comment:
            if char == "\n":
                line_comment = False
        elif block_comment:
            if following == "*/":
                block_comment = False
                index += 1
        elif quote:
            if char == "\\":
                index += 1
            elif char == quote:
                if index + 1 < len(sql) and sql[index + 1] == quote:
                    index += 1
                else:
                    quote = None
        elif following == "--":
            line_comment = True
            index += 1
        elif following == "/*":
            block_comment = True
            index += 1
        elif char in ("'", '"', "`"):
            quote = char
        elif char == ";":
            statements.append(sql[start:index + 1].strip())
            start = index + 1
        index += 1
    if quote or block_comment:
        raise ValueError("unfinished SQL string/comment")
    statements.append(sql[start:].strip())
    return [s for s in statements if re.sub(r"(?m)^\s*--.*$", "", s).strip()]


def counts(tables: list[dict]) -> dict:
    return {
        "tables": len(tables),
        "engines": dict(sorted(Counter(t["engine"] for t in tables).items())),
        "hubs": sum(t["name"].startswith("h_") for t in tables),
        "links": sum(t["name"].startswith("l_") for t in tables),
        "satellites": sum(t["name"].startswith("s_") for t in tables),
    }


def apply_file(database: CHRuntime, source: str, namespace: str) -> dict:
    path = ROOT / source
    report = {"path": source, "sha256": sha256(path), "statements": []}
    for number, original in enumerate(split_statements(path.read_text()), 1):
        executed = re.sub(r"\b" + re.escape(namespace) + r"\b", database.database, original)
        entry = {"index": number, "original_sql": original, "executed_sql": executed}
        try:
            database.execute(executed)
            entry["status"] = "executed"
        except Exception as error:
            entry.update(status="error", error_type=type(error).__name__, error=str(error))
            report["statements"].append(entry)
            report["passed"] = False
            return report
        report["statements"].append(entry)
    report["passed"] = True
    return report


def physical_dv_probes(database: CHRuntime) -> list[dict]:
    """Synthetic probes use the actual UInt64/DateTime64 application tables."""
    results = []
    database.insert("h_person", ["person_hk", "person_bk", "load_dt", "record_source"], [
        (1, "probe-person", "2026-01-01 00:00:00.000", "ddl-check"),
        (1, "probe-person", "2026-01-01 00:00:00.000", "ddl-check"),
    ])
    observed = database.query("SELECT count() AS rows, uniqExact(person_hk) AS distinct_keys FROM h_person")
    results.append({"id": "P1", "property": "MergeTree does not enforce business-key uniqueness",
                    "expected": [{"rows": 2, "distinct_keys": 1}], "observed": observed,
                    "passed": observed == [{"rows": 2, "distinct_keys": 1}]})

    database.insert("s_platform_attributes", ["platform_hk", "platform_name", "load_dt", "record_source", "hashdiff"], [
        (10, "first", "2026-01-01 00:00:00.000", "ddl-check", "first-payload"),
        (10, "revised", "2026-01-02 00:00:00.000", "ddl-check", "revised-payload"),
    ])
    before = database.query("SELECT platform_name FROM s_platform_attributes ORDER BY load_dt")
    database.execute("OPTIMIZE TABLE s_platform_attributes FINAL")
    after = database.query("SELECT platform_name FROM s_platform_attributes ORDER BY load_dt")
    expected = [{"platform_name": "first"}, {"platform_name": "revised"}]
    results.append({"id": "P2", "property": "different load_dt sorting keys survive a FINAL merge",
                    "expected": expected, "before": before, "after": after,
                    "passed": before == expected and after == expected})

    database.insert("s_person_platform_account_episode", ["link_hk", "episode_id", "valid_from", "valid_to",
                    "load_dt", "is_retracted", "record_source", "source_ref", "hashdiff"], [
        (11, "episode-1", None, "2026-02-01 00:00:00.000", "2026-01-01 00:00:00.000", False,
         "ddl-check", "first-observation", "first"),
        (11, "episode-1", None, None, "2026-01-03 00:00:00.000", False,
         "ddl-check", "revised-observation", "second"),
    ])
    observed = database.query("""SELECT episode_id, valid_from IS NULL AS open_lower,
      valid_to IS NULL AS open_upper, source_ref FROM
      (SELECT *, row_number() OVER (PARTITION BY link_hk,episode_id ORDER BY load_dt DESC) AS rn
       FROM s_person_platform_account_episode) WHERE rn=1""")
    expected = [{"episode_id": "episode-1", "open_lower": 1, "open_upper": 1, "source_ref": "revised-observation"}]
    results.append({"id": "P3", "property": "latest DateTime64 episode retains NULL bounds and provenance",
                    "expected": expected, "observed": observed, "passed": observed == expected})

    database.insert("s_activity_actor_assertion", ["link_hk", "assertion_id", "claim_kind", "relation_meaning",
                    "knowledge_cutoff", "rule_version", "load_dt", "is_retracted", "record_source", "source_ref", "hashdiff"], [
        (12, "source-assertion", "source", "actor", None, None, "2026-01-04 00:00:00.000", False,
         "ddl-check", "source-evidence", "source-payload"),
        (12, "derived-assertion", "derived", "actor", "2026-01-03 00:00:00.000", "account_history_v1",
         "2026-01-04 00:00:00.000", False, "ddl-check", "derived-evidence", "derived-payload"),
    ])
    observed = database.query("""SELECT assertion_id,claim_kind,knowledge_cutoff IS NULL AS absent_cutoff,
      rule_version,source_ref FROM s_activity_actor_assertion ORDER BY assertion_id""")
    expected = [
        {"assertion_id": "derived-assertion", "claim_kind": "derived", "absent_cutoff": 0,
         "rule_version": "account_history_v1", "source_ref": "derived-evidence"},
        {"assertion_id": "source-assertion", "claim_kind": "source", "absent_cutoff": 1,
         "rule_version": None, "source_ref": "source-evidence"},
    ]
    results.append({"id": "P4", "property": "nullable source basis and explicit derived basis round-trip",
                    "expected": expected, "observed": observed, "passed": observed == expected})
    return results


def verify_group(label: str, namespace: str, sources: list[str], expected_tables: int) -> dict:
    result = {"name": label, "original_namespace": namespace, "sources": [], "passed": False}
    with CHRuntime(label="ddl_" + label) as database:
        result["execution_namespace"] = database.database
        base_tables = None
        for source in sources:
            source_result = apply_file(database, source, namespace)
            result["sources"].append(source_result)
            if not source_result["passed"]:
                result["environment"] = database.environment(include_tables=True)
                return result
            if source == "datavault/ddl.sql":
                base_tables = database.environment(include_tables=True)["tables"]
                result["base_counts"] = counts(base_tables)
        environment = database.environment(include_tables=True)
        result["environment"] = environment
        result["counts"] = counts(environment["tables"])
        result["expected_tables"] = expected_tables
        checks = [len(environment["tables"]) == expected_tables]
        if base_tables is not None:
            after_by_name = {t["name"]: t for t in environment["tables"]}
            unchanged = all(after_by_name.get(t["name"]) == t for t in base_tables)
            result["base_definitions_unchanged_by_extension"] = unchanged
            checks += [unchanged, result["base_counts"]["tables"] == 33,
                       (result["counts"]["hubs"], result["counts"]["links"], result["counts"]["satellites"]) == (8, 11, 21)]
            result["storage_probes"] = physical_dv_probes(database)
            checks.extend(probe["passed"] for probe in result["storage_probes"])
        result["passed"] = all(checks)
    return result


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=ROOT / "results" / "ddl_checks.json")
    args = parser.parse_args()
    report = {
        "checked_at_utc": datetime.now(timezone.utc).isoformat(),
        "scope": "Original supplied application DDL; isolated namespaces; synthetic storage probes only; no ETL or analytical timings",
        "namespace_change_only": True,
        "groups": [],
        "source_hashes": {name: sha256(ROOT / name) for name in [
            "model_validation/verify_ddl.py", "model_validation/ch_runtime.py", "model_validation/requirements.txt"]},
    }
    try:
        with CHRuntime(label="ddl_anchor") as anchor:
            report["runtime"] = anchor.environment()
            for label, namespace, sources, expected in (
                ("datavault", "datavault", ["datavault/ddl.sql", "datavault/model_extensions.sql"], 40),
                ("normalized_model", "normalized_model", ["normalized_model/ddl.sql"], 10),
                ("datamart", "datamart", ["datamart/ddl.sql"], 10),
            ):
                group = verify_group(label, namespace, sources, expected)
                report["groups"].append(group)
                print(json.dumps({"group": label, "passed": group["passed"], "counts": group.get("counts")}, ensure_ascii=False), flush=True)
        report["all_passed"] = all(group["passed"] for group in report["groups"]) and len(report["groups"]) == 3
    except Exception as error:
        report.update(all_passed=False, execution_error={"type": type(error).__name__, "message": str(error)})
        print(type(error).__name__ + ": " + str(error), file=sys.stderr, flush=True)
    report["summary"] = {
        "application_tables_created": sum(g.get("counts", {}).get("tables", 0) for g in report["groups"]),
        "ddl_statements_executed": sum(sum(s["status"] == "executed" for s in source["statements"])
            for group in report["groups"] for source in group["sources"]),
        "storage_probes_passed": sum(p["passed"] for g in report["groups"] for p in g.get("storage_probes", [])),
    }
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
    print(json.dumps({"all_passed": report["all_passed"], **report["summary"], "report": str(args.output)}, ensure_ascii=False), flush=True)
    return 0 if report["all_passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
