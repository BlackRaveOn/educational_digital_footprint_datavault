"""Reproduce bounded model checks with manual answers and an independent SQL reference.

Run from the repository root:
    python model_validation/verify_model.py --output results/model_checks.json

All checks use explicit exceptions and therefore remain active under python -O.
No performance measurements, analytical aggregates or original educational data
are used.  The report counts requirement groups, not individual comparisons.
"""

from __future__ import annotations

import argparse
from copy import deepcopy
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import platform
from typing import Any

from ch_runtime import CHRuntime
from dv_store import DVStore
from dv_store import evaluate_fixture as evaluate_dv
from reference_normalized import NormalizedReference
from reference_normalized import evaluate_fixture as evaluate_normalized


HERE = Path(__file__).resolve().parent


def _equal(actual: Any, expected: Any, context: str) -> None:
    if actual != expected:
        raise RuntimeError(f"{context}: expected {expected!r}; received {actual!r}")


def _status(values: list[Any]) -> str:
    return "unknown" if not values else "unique" if len(values) == 1 else "ambiguous"


def _claim_answers(claims: list[dict[str, Any]]) -> dict[str, Any]:
    return {
        claim["claim_id"]: {name: claim[name] for name in ("diagnostic", "basis_candidates", "assessment_cutoff")}
        for claim in claims
    }


def _manual_answers(result: dict[str, Any], expected: dict[str, Any], context: str) -> dict[str, Any]:
    rows = {row["event_id"]: row for row in result["events"]}
    _equal(sorted(rows), sorted(expected), f"{context}: visible event identities")
    observed = {}
    for event_id, answer in expected.items():
        row = rows[event_id]
        projection = {
            "actor": row["actor"]["candidates"],
            "object_project": row["project"]["object_context"]["candidates"],
            "declared_project": row["project"]["declared"]["candidates"],
            "actor_claims": _claim_answers(row["actor_claims"]),
            "project_claims": _claim_answers(row["project_claims"]),
        }
        for name in answer:
            if name not in projection:
                projection[name] = row[name]
        _equal(projection, answer, f"{context}: {event_id}")
        _equal(row["actor"]["status"], _status(answer["actor"]), f"{context}: actor status")
        _equal(row["project"]["object_context"]["status"], _status(answer["object_project"]), f"{context}: object-project status")
        _equal(row["project"]["declared"]["status"], _status(answer["declared_project"]), f"{context}: declared-project status")
        observed[event_id] = projection
    return observed


def _digest(value: Any) -> str:
    return hashlib.sha256(json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def _check_pair(fixture: dict[str, Any], cutoff: int, context: str,
                storage_evidence: dict[str, Any] | None = None) -> tuple[dict[str, Any], dict[str, Any]]:
    before = _digest(fixture)
    dv_store = DVStore(fixture, cutoff)
    try:
        dv = dv_store.evaluate()
        if storage_evidence is not None and "data_vault" not in storage_evidence:
            storage_evidence["data_vault"] = dv_store.connection.environment(include_tables=True)
    finally:
        dv_store.close()
    reference = NormalizedReference(fixture, cutoff)
    try:
        normalized = reference.result()
        if storage_evidence is not None and "normalized_reference" not in storage_evidence:
            storage_evidence["normalized_reference"] = reference.connection.environment(include_tables=True)
    finally:
        reference.close()
    _equal(dv, normalized, f"{context}: full Data Vault / normalized SQL result, including provenance")
    _equal(_digest(fixture), before, f"{context}: input immutability")
    return dv, normalized


def _property(name: str, fixture: dict[str, Any], cutoff: int, original: dict[str, Any], context: str) -> dict[str, Any]:
    changed = deepcopy(fixture)
    if name == "duplicate_and_reverse":
        changed = {family: list(reversed(rows)) + deepcopy(rows) for family, rows in changed.items()}
    elif name == "without_memberships_same_interpretation":
        changed["memberships"] = []
    elif name == "remove_future_rows_same_past":
        changed = {family: [r for r in rows if r["loaded_at"] <= cutoff] for family, rows in changed.items()}
    else:
        raise RuntimeError(f"unknown verification property {name}")
    result, _ = _check_pair(changed, cutoff, f"{context}: {name}")
    _equal(result, original, f"{context}: {name}")
    return {"name": name, "cutoff": cutoff, "passed": True, "result_sha256": _digest(result)}


def _rejected(function: Any, fixture: dict[str, Any], cutoff: int, context: str) -> str:
    try:
        function(fixture, cutoff)
    except ValueError as error:
        return str(error)
    except Exception as error:
        raise RuntimeError(f"{context}: unexpected {type(error).__name__}: {error}") from error
    raise RuntimeError(f"{context}: invalid fixture was accepted")


def _verify(fixtures_path: Path, runtime_environment: dict[str, Any]) -> dict[str, Any]:
    specification = json.loads(fixtures_path.read_text())
    groups, failures = [], []
    storage_evidence: dict[str, Any] = {}
    for case in specification["cases"]:
        group: dict[str, Any] = {"id": case["id"], "description": case["description"], "passed": False}
        try:
            if "rejects" in case:
                records = []
                for variant in case["rejects"]:
                    context = f'{case["id"]}/{variant["label"]}'
                    dv_error = _rejected(evaluate_dv, variant["fixture"], variant["cutoff"], context + "/DV")
                    normalized_error = _rejected(evaluate_normalized, variant["fixture"], variant["cutoff"], context + "/normalized")
                    records.append({"label": variant["label"], "cutoff": variant["cutoff"],
                                    "dv_rejected": True, "normalized_rejected": True,
                                    "dv_message": dv_error, "normalized_message": normalized_error})
                group["rejections"] = records
            else:
                snapshots, properties = [], []
                for snap in case["snapshots"]:
                    cutoff = snap["cutoff"]
                    context = f'{case["id"]}/cutoff={cutoff}'
                    result, reference_result = _check_pair(case["fixture"], cutoff, context, storage_evidence)
                    observed = _manual_answers(result, snap["expected"], context)
                    snapshots.append({"cutoff": cutoff, "expected": snap["expected"], "observed": observed,
                                      "dv_equals_normalized_including_provenance": True,
                                      "result_sha256": _digest(result),
                                      "actual_data_vault": result,
                                      "actual_normalized_reference": reference_result})
                    for name in case.get("properties", []):
                        properties.append(_property(name, case["fixture"], cutoff, result, context))
                group["snapshots"] = snapshots
                if properties:
                    group["properties"] = properties
            group["passed"] = True
        except Exception as error:
            group["failure"] = f"{type(error).__name__}: {error}"
            failures.append({"id": case["id"], "error": group["failure"]})
        groups.append(group)
    return {
        "provenance": {
            "kind": "new_synthetic_data_model_verification",
            "uses_original_educational_data": False,
            "executes_clickhouse": True,
            "executes_clickhouse_model_ddl_and_queries": True,
            "verifies_original_clickhouse_ddl_runtime": False,
            "performance_experiment": False,
            "independent_reference": "normalized, versioned ClickHouse tables; MAX plus JOIN for revision selection; no import of dv_store",
            "validation_boundary": "Python checks source identity, references, types, duplicate/conflict rules and input visibility; ClickHouse stores rows and executes SQL joins, latest-version selection and interval predicates.",
        },
        "environment": {"python": platform.python_version(), "clickhouse": runtime_environment,
                        "executed_at_utc": datetime.now(timezone.utc).isoformat()},
        "executed_storage_evidence": storage_evidence,
        "fixtures_file": fixtures_path.name,
        "counting_unit": specification["counting_unit"],
        "summary": {"groups": len(groups), "passed": sum(g["passed"] for g in groups),
                    "all_passed": not failures,
                    "hand_designed_snapshots": sum(len(c.get("snapshots", [])) for c in specification["cases"]),
                    "invalid_input_variants": sum(len(c.get("rejects", [])) for c in specification["cases"])},
        "source_sha256": {name: hashlib.sha256((HERE / name).read_bytes()).hexdigest()
                          for name in ("ch_runtime.py", "dv_store.py", "reference_normalized.py", "verify_model.py")},
        "fixtures_sha256": hashlib.sha256(fixtures_path.read_bytes()).hexdigest(),
        "groups": groups,
        "failures": failures,
        "limits": [
            "Bounded manually specified examples are not a proof for all histories.",
            "Membership rows express registered participation, without temporal-role reconstruction.",
            "Source identities, evidence references and episode identifiers are supplied by the fixtures.",
            "The check executes the declared model tables and interpretation queries in ClickHouse; it does not replay an original educational ingestion pipeline.",
            "MergeTree does not enforce unique or foreign keys; these ingestion constraints are explicitly validated in Python before interpretation.",
            "An embedded ClickHouse run is not a distributed-server, concurrency or performance experiment; the actual runtime mode is recorded above.",
        ],
    }


def verify(fixtures_path: Path = HERE / "fixtures.json") -> dict[str, Any]:
    # Keep one owning session alive for the whole run.  Individual model
    # databases are still isolated and dropped after each evaluation.
    with CHRuntime(label="verification_environment") as runtime:
        return _verify(fixtures_path, runtime.environment())


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--fixtures", type=Path, default=HERE / "fixtures.json")
    parser.add_argument("--output", type=Path, default=HERE.parent / "results/model_checks.json")
    args = parser.parse_args()
    report = verify(args.fixtures)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
    print(json.dumps({"output": str(args.output), "summary": report["summary"], "failures": report["failures"]}, ensure_ascii=False))
    return 0 if report["summary"]["all_passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
