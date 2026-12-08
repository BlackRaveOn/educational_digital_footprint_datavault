"""Demonstrate four bounded counterexamples to weakened interpretation rules.

Run from the repository root:
    python model_validation/verify_counterexamples.py --output results/counterexample_checks.json

Inputs are reused from M03/M06/M09/M10. These are not additional independent
datasets, implementations of competing methods, or a performance experiment.
The unchanged DV and normalized implementations must agree in full and match
the manually specified focused answer. A separate, deliberately weakened SQL
calculation must produce the specified incorrect answer on that same input.
"""
from __future__ import annotations

import argparse
from copy import deepcopy
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
from typing import Any

from ch_runtime import CHRuntime, sql_literal
from dv_store import DVStore
from reference_normalized import NormalizedReference


HERE = Path(__file__).resolve().parent
ROOT = HERE.parent


def require_equal(actual: Any, expected: Any, context: str) -> None:
    if actual != expected:
        raise RuntimeError(f"{context}: expected {expected!r}; received {actual!r}")


def digest(value: Any) -> str:
    encoded = json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(encoded.encode()).hexdigest()


def actor_answer(event_id: str, candidates: list[str]) -> dict[str, Any]:
    return {
        "event_id": event_id,
        "actor_candidates": candidates,
        "actor_status": "unknown" if not candidates else "unique" if len(candidates) == 1 else "ambiguous",
    }


def claim_projection(claim: dict[str, Any]) -> dict[str, Any]:
    return {key: claim[key] for key in (
        "target_id", "knowledge_cutoff", "diagnostic", "basis_candidates", "assessment_cutoff",
    )}


def event_by_id(result: dict[str, Any], event_id: str) -> dict[str, Any]:
    rows = [row for row in result["events"] if row["event_id"] == event_id]
    if len(rows) != 1:
        raise RuntimeError(f"expected one visible event {event_id}")
    return rows[0]


def project_focus(row: dict[str, Any], claim: dict[str, Any]) -> dict[str, Any]:
    return {
        "event_id": row["event_id"],
        "object_project_candidates": row["project"]["object_context"]["candidates"],
        "declared_project_candidates": row["project"]["declared"]["candidates"],
        "assertion": {key: claim[key] for key in (
            "claim_id", "target_id", "meaning", "diagnostic", "basis_candidates", "assessment_cutoff",
        )},
    }


def focus(result: dict[str, Any], case_id: str) -> dict[str, Any]:
    if case_id in ("C01", "C04"):
        event_id = "event:late" if case_id == "C01" else "event:ambiguous"
        row = event_by_id(result, event_id)
        answer = actor_answer(event_id, row["actor"]["candidates"])
        require_equal(answer["actor_status"], row["actor"]["status"], "full-model actor status")
        return answer
    row = event_by_id(result, "event:1")
    if case_id == "C02":
        selected = {claim["claim_id"]: claim_projection(claim) for claim in row["actor_claims"]
                    if claim["claim_id"] in ("derived:A", "derived:unsupported")}
        return {"event_id": row["event_id"], "current_actor_candidates": row["actor"]["candidates"],
                "claims": selected}
    if case_id == "C03":
        claim = next(claim for claim in row["project_claims"] if claim["claim_id"] == "declared:Q")
        return project_focus(row, claim)
    raise RuntimeError("unknown counterexample")


def derived_answer(target: str, diagnostic: str, basis: list[str], assessment: int) -> dict[str, Any]:
    return {"target_id": target, "knowledge_cutoff": 70, "diagnostic": diagnostic,
            "basis_candidates": basis, "assessment_cutoff": assessment}


CASES = (
    {
        "id": "C01", "source_group": "M03", "cutoff": 120,
        "weakened_rule": "Ignore episode identity; retain only the last version of each account/person pair.",
        "expected": actor_answer("event:late", ["person:A"]),
        "expected_weakened": actor_answer("event:late", []),
        "interpretation": "A correction to episode A1 must not discard the independent later episode A2.",
    },
    {
        "id": "C02", "source_group": "M10", "cutoff": 120,
        "weakened_rule": "Assess a derived claim at the current cutoff instead of its recorded knowledge_cutoff.",
        "expected": {"event_id": "event:1", "current_actor_candidates": ["person:B"], "claims": {
            "derived:A": derived_answer("person:A", "supported", ["person:A"], 70),
            "derived:unsupported": derived_answer("person:B", "unsupported", ["person:A"], 70),
        }},
        "expected_weakened": {"event_id": "event:1", "current_actor_candidates": ["person:B"], "claims": {
            "derived:A": derived_answer("person:A", "unsupported", ["person:B"], 120),
            "derived:unsupported": derived_answer("person:B", "supported", ["person:B"], 120),
        }},
        "interpretation": "Later corrections must not replace the evidence cutoff of a recorded derivation.",
    },
    {
        "id": "C03", "source_group": "M09", "cutoff": 100,
        "weakened_rule": "Ignore relation meaning; compare every source project claim with the object-derived project context.",
        "expected": {"event_id": "event:1", "object_project_candidates": ["project:P"],
                     "declared_project_candidates": ["project:Q"], "assertion": {
                         "claim_id": "declared:Q", "target_id": "project:Q", "meaning": "declared_project",
                         "diagnostic": "separate_meaning", "basis_candidates": None, "assessment_cutoff": None,
                     }},
        "expected_weakened": {"event_id": "event:1", "object_project_candidates": ["project:P"],
                              "declared_project_candidates": ["project:Q"], "assertion": {
                                  "claim_id": "declared:Q", "target_id": "project:Q", "meaning": "declared_project",
                                  "diagnostic": "disagrees", "basis_candidates": ["project:P"], "assessment_cutoff": 100,
                              }},
        "interpretation": "Different meanings of project relations must not create a diagnostic contradiction by themselves.",
    },
    {
        "id": "C04", "source_group": "M06", "cutoff": 100,
        "weakened_rule": "Replace a nonempty candidate set with its lexicographically smallest member.",
        "expected": actor_answer("event:ambiguous", ["person:A", "person:B"]),
        "expected_weakened": actor_answer("event:ambiguous", ["person:A"]),
        "interpretation": "A deterministic choice does not establish that an ambiguous correspondence is unique.",
    },
)


class WeakenedSQL:
    """Small raw-input tables used only to execute the stated simplifications.

    This is deliberately not a complete model implementation. It has no
    alternative storage-method claim and is never used as a reference oracle.
    """

    def __init__(self, fixture: dict[str, Any], cutoff: int):
        self.cutoff = cutoff
        self.connection = CHRuntime(label="counterexample_weakened")
        self.queries: list[str] = []
        self.fixture = fixture
        try:
            for family, fields in (
                ("account_episodes", "episode_id String,account_id String,person_id String"),
                ("project_episodes", "episode_id String,object_id String,project_id String"),
            ):
                self.connection.execute(f"CREATE TABLE {family} ({fields},valid_from Nullable(Int64),"
                                        "valid_to Nullable(Int64),loaded_at Int64,retracted UInt8) "
                                        "ENGINE=MergeTree ORDER BY (episode_id,loaded_at)")
                columns = (["episode_id", "account_id", "person_id"] if family == "account_episodes"
                           else ["episode_id", "object_id", "project_id"])
                columns += ["valid_from", "valid_to", "loaded_at", "retracted"]
                self.connection.insert(family, columns, [tuple(row[name] for name in columns)
                                                        for row in fixture.get(family, [])])
            self.connection.execute("CREATE TABLE project_claims (claim_id String,event_id String,target_id String,"
                                    "kind String,meaning String,loaded_at Int64,retracted UInt8) "
                                    "ENGINE=MergeTree ORDER BY (claim_id,loaded_at)")
            columns = ["claim_id", "event_id", "target_id", "kind", "meaning", "loaded_at", "retracted"]
            self.connection.insert("project_claims", columns,
                                   [tuple(row[name] for name in columns) for row in fixture.get("project_claims", [])])
        except Exception:
            self.connection.close()
            raise

    def query(self, sql: str) -> list[dict[str, Any]]:
        self.queries.append(sql)
        return self.connection.query(sql)

    def event(self, event_id: str) -> dict[str, Any]:
        return next(row for row in self.fixture["events"]
                    if row["id"] == event_id and row["loaded_at"] <= self.cutoff)

    def candidates(self, event: dict[str, Any], project: bool = False,
                   latest_pair_only: bool = False, first_only: bool = False) -> list[str]:
        table, source, target = (("project_episodes", "object_id", "project_id") if project
                                 else ("account_episodes", "account_id", "person_id"))
        if event[source] is None:
            return []
        partition = f"{source},{target}" if latest_pair_only else "episode_id"
        sql = (f"SELECT DISTINCT {target} AS candidate FROM (SELECT *,row_number() OVER "
               f"(PARTITION BY {partition} ORDER BY loaded_at DESC) AS rn FROM {table} "
               f"WHERE loaded_at<={sql_literal(self.cutoff)}) WHERE rn=1 AND retracted=0 "
               f"AND {source}={sql_literal(event[source])} "
               f"AND (valid_from IS NULL OR valid_from<={sql_literal(event['occurred_at'])}) "
               f"AND (valid_to IS NULL OR {sql_literal(event['occurred_at'])}<valid_to) ORDER BY candidate")
        if first_only:
            sql += " LIMIT 1"
        return [row["candidate"] for row in self.query(sql)]

    def run(self, case_id: str) -> dict[str, Any]:
        if case_id in ("C01", "C04"):
            event_id = "event:late" if case_id == "C01" else "event:ambiguous"
            values = self.candidates(self.event(event_id), latest_pair_only=case_id == "C01",
                                     first_only=case_id == "C04")
            return actor_answer(event_id, values)
        event = self.event("event:1")
        if case_id == "C02":
            values = self.candidates(event)
            claims = {}
            for claim in self.fixture["actor_claims"]:
                if claim["claim_id"] in ("derived:A", "derived:unsupported") and claim["loaded_at"] <= self.cutoff:
                    claims[claim["claim_id"]] = {
                        "target_id": claim["target_id"], "knowledge_cutoff": claim["knowledge_cutoff"],
                        "diagnostic": "supported" if values == [claim["target_id"]] else "unsupported",
                        "basis_candidates": values, "assessment_cutoff": self.cutoff,
                    }
            return {"event_id": event["id"], "current_actor_candidates": values, "claims": claims}
        if case_id == "C03":
            values = self.candidates(event, project=True)
            rows = self.query("SELECT * FROM (SELECT *,row_number() OVER (PARTITION BY claim_id "
                              "ORDER BY loaded_at DESC) AS rn FROM project_claims "
                              f"WHERE loaded_at<={sql_literal(self.cutoff)}) WHERE rn=1 AND retracted=0 "
                              f"AND event_id={sql_literal(event['id'])} AND kind='source' ORDER BY claim_id")
            declared = sorted({row["target_id"] for row in rows if row["meaning"] == "declared_project"})
            claim = next(row for row in rows if row["claim_id"] == "declared:Q")
            # Deliberately omit the meaning guard; the two relation channels
            # themselves are retained so the only removed rule is comparability.
            target = claim["target_id"]
            diagnostic = ("unknown" if not values else "agrees" if values == [target]
                          else "disagrees" if len(values) == 1 else "ambiguous" if target in values
                          else "not_in_context")
            assertion = {key: claim[key] for key in ("claim_id", "target_id", "meaning")}
            assertion.update(diagnostic=diagnostic, basis_candidates=values, assessment_cutoff=self.cutoff)
            return {"event_id": event["id"], "object_project_candidates": values,
                    "declared_project_candidates": declared, "assertion": assertion}
        raise RuntimeError("unknown counterexample")


def verify(fixtures_path: Path) -> dict[str, Any]:
    specification = json.loads(fixtures_path.read_text())
    originals = {case["id"]: case["fixture"] for case in specification["cases"] if "fixture" in case}
    report: dict[str, Any] = {
        "executed_at_utc": datetime.now(timezone.utc).isoformat(),
        "provenance": {
            "kind": "bounded_counterexamples_to_own_weakened_rules",
            "uses_original_educational_data": False, "executes_clickhouse": True,
            "reuses_semantic_fixtures": ["M03", "M10", "M09", "M06"],
            "is_competing_methods_comparison": False, "performance_experiment": False,
            "counting_unit": "one deliberately weakened rule and its fixed counterexample; reused inputs are not new independent experiments",
        },
        "source_sha256": {str(path.relative_to(ROOT)): hashlib.sha256(path.read_bytes()).hexdigest()
                          for path in (HERE / "verify_counterexamples.py", HERE / "dv_store.py",
                                       HERE / "reference_normalized.py", HERE / "ch_runtime.py",
                                       HERE / "requirements.txt")},
        "fixtures_sha256": hashlib.sha256(fixtures_path.read_bytes()).hexdigest(),
        "cases": [], "failures": [],
        "limits": [
            "These are four fixed counterexamples to precisely stated simplifications of this specification, not proofs of minimal conditions for all possible models.",
            "The simplified SQL is intentionally incomplete and does not represent any external implementation, Data Vault alternative, or competing temporal-data method.",
            "DV and normalized models receive identical inputs and are compared in full, including provenance; the manually expected and weakened answers use the same focused projection.",
            "C03 removes the relation-meaning guard in diagnostics; it does not invent a priority or union policy for a single project field.",
            "The full derivation rules are the existing fixed account_history_v1 and object_history_v1, not an interpreter for arbitrary rule versions.",
            "The original production ETL, working data, hash-key generation, migration effort, concurrency and analytical timings are outside this series.",
        ],
    }
    with CHRuntime(label="counterexample_anchor") as anchor:
        report["runtime"] = anchor.environment()
        for definition in CASES:
            record = deepcopy(definition)
            fixture = deepcopy(originals[definition["source_group"]])
            record["input"] = fixture
            record["input_sha256"] = digest(fixture)
            record["passed"] = False
            try:
                dv = DVStore(fixture, definition["cutoff"])
                try:
                    dv_result = dv.evaluate()
                    record["dv_environment"] = dv.connection.environment(include_tables=True)
                finally:
                    dv.close()
                reference = NormalizedReference(fixture, definition["cutoff"])
                try:
                    normalized = reference.result()
                    record["normalized_environment"] = reference.connection.environment(include_tables=True)
                finally:
                    reference.close()
                require_equal(dv_result, normalized, definition["id"] + ": full models including provenance")
                record["actual_data_vault"] = dv_result
                record["actual_normalized_reference"] = normalized
                record["full_models_equal_including_provenance"] = True
                record["dv_focus"] = focus(dv_result, definition["id"])
                record["normalized_focus"] = focus(normalized, definition["id"])
                require_equal(record["dv_focus"], definition["expected"], definition["id"] + ": manual expectation / DV")
                require_equal(record["normalized_focus"], definition["expected"], definition["id"] + ": manual expectation / reference")
                weakened = WeakenedSQL(fixture, definition["cutoff"])
                try:
                    record["actual_weakened"] = weakened.run(definition["id"])
                    record["weakened_environment"] = weakened.connection.environment(include_tables=True)
                    record["weakened_queries"] = weakened.queries
                finally:
                    weakened.connection.close()
                require_equal(record["actual_weakened"], definition["expected_weakened"], definition["id"] + ": specified weakened result")
                if record["actual_weakened"] == definition["expected"]:
                    raise RuntimeError("the weakened rule unexpectedly preserved the expected answer")
                require_equal(digest(fixture), record["input_sha256"], definition["id"] + ": input immutability")
                record["counterexample_detected"] = True
                record["passed"] = True
            except Exception as error:
                record["failure"] = f"{type(error).__name__}: {error}"
                report["failures"].append({"id": definition["id"], "failure": record["failure"]})
            report["cases"].append(record)
    report["summary"] = {
        "counterexamples": len(report["cases"]),
        "full_models_match_manual_answer": sum(case.get("dv_focus") == case["expected"]
                                              and case.get("normalized_focus") == case["expected"] for case in report["cases"]),
        "weakened_rules_disagree_as_specified": sum(case.get("counterexample_detected", False) for case in report["cases"]),
        "passed": sum(case["passed"] for case in report["cases"]),
        "all_passed": not report["failures"],
    }
    return report


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--fixtures", type=Path, default=HERE / "fixtures.json")
    parser.add_argument("--output", type=Path, default=ROOT / "results/counterexample_checks.json")
    args = parser.parse_args()
    report = verify(args.fixtures)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
    print(json.dumps({"output": str(args.output), "summary": report["summary"], "failures": report["failures"]}, ensure_ascii=False))
    return 0 if report["summary"]["all_passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
