"""Independent normalized, versioned SQL reference for the model contract.

This module does not import the Data Vault implementation.  Events contain
their observed account/object references directly.  Assignment identities and
their revisions occupy ordinary normalized relations.  ClickHouse performs
latest-version selection, interval evaluation and the event/assignment joins.
Python validates the ingestion contract and assembles the result document.
This is a semantic reference, not a benchmark of physical database products.
"""

from __future__ import annotations

import json
from typing import Any

from ch_runtime import CHRuntime, sql_literal


KINDS = {"person", "project", "account", "repository", "stream_topic", "task_card"}
OBJECT_KINDS = {"repository", "stream_topic", "task_card"}
FAMILIES = (
    "entities", "events", "memberships", "account_episodes", "project_episodes",
    "actor_claims", "project_claims",
)
FIELDS = {
    "entities": {"id", "kind", "source", "business_key", "loaded_at", "record_source"},
    "events": {"id", "source", "business_key", "account_id", "object_id", "occurred_at", "loaded_at", "record_source", "evidence"},
    "memberships": {"membership_id", "person_id", "project_id", "loaded_at", "record_source"},
    "account_episodes": {"episode_id", "account_id", "person_id", "valid_from", "valid_to", "loaded_at", "retracted", "record_source", "evidence"},
    "project_episodes": {"episode_id", "object_id", "project_id", "valid_from", "valid_to", "loaded_at", "retracted", "record_source", "evidence"},
    "actor_claims": {"claim_id", "event_id", "target_id", "kind", "meaning", "knowledge_cutoff", "rule_version", "loaded_at", "retracted", "record_source", "evidence"},
    "project_claims": {"claim_id", "event_id", "target_id", "kind", "meaning", "knowledge_cutoff", "rule_version", "loaded_at", "retracted", "record_source", "evidence"},
}

SCHEMA = (
    """CREATE TABLE entities (
      id String, kind String, source String, business_key String,
      loaded_at Int64, record_source String
    ) ENGINE = MergeTree ORDER BY (kind, source, business_key, id)""",
    """CREATE TABLE events (
      id String, source String, business_key String, account_id String,
      object_id Nullable(String), occurred_at Int64, loaded_at Int64,
      record_source String, evidence String
    ) ENGINE = MergeTree ORDER BY (source, business_key, id)""",
    """CREATE TABLE memberships (
      membership_id String, person_id String, project_id String,
      loaded_at Int64, record_source String
    ) ENGINE = MergeTree ORDER BY (person_id, project_id, membership_id)""",
    """CREATE TABLE account_assignments (
      episode_id String, account_id String, person_id String
    ) ENGINE = MergeTree ORDER BY (account_id, episode_id)""",
    """CREATE TABLE account_assignment_versions (
      episode_id String, valid_from Nullable(Int64), valid_to Nullable(Int64),
      loaded_at Int64, retracted UInt8, record_source String, evidence String
    ) ENGINE = MergeTree ORDER BY (episode_id, loaded_at)""",
    """CREATE TABLE project_assignments (
      episode_id String, object_id String, project_id String
    ) ENGINE = MergeTree ORDER BY (object_id, episode_id)""",
    """CREATE TABLE project_assignment_versions (
      episode_id String, valid_from Nullable(Int64), valid_to Nullable(Int64),
      loaded_at Int64, retracted UInt8, record_source String, evidence String
    ) ENGINE = MergeTree ORDER BY (episode_id, loaded_at)""",
    """CREATE TABLE claims (
      family String, claim_id String, event_id String, target_id String,
      kind String, meaning String, knowledge_cutoff Nullable(Int64),
      rule_version Nullable(String)
    ) ENGINE = MergeTree ORDER BY (family, event_id, claim_id)""",
    """CREATE TABLE claim_versions (
      family String, claim_id String, loaded_at Int64, retracted UInt8,
      record_source String, evidence String
    ) ENGINE = MergeTree ORDER BY (family, claim_id, loaded_at)""",
)


def _integer(value: Any, field: str) -> int:
    if type(value) is not int or not -(2**63) <= value < 2**63:
        raise ValueError(f"{field} must be a signed 64-bit integer")
    return value


def _string(value: Any, field: str) -> str:
    if not isinstance(value, str) or not value:
        raise ValueError(f"{field} must be a nonempty string")
    return value


def _boolean(value: Any, field: str) -> bool:
    if type(value) is not bool:
        raise ValueError(f"{field} must be boolean")
    return value


def _field(row: dict[str, Any], name: str) -> Any:
    if name not in row:
        raise ValueError(f"missing field {name}")
    return row[name]


def _interval(row: dict[str, Any]) -> None:
    for name in ("valid_from", "valid_to"):
        value = _field(row, name)
        if value is not None:
            _integer(value, name)
    if row["valid_from"] is not None and row["valid_to"] is not None:
        if row["valid_from"] >= row["valid_to"]:
            raise ValueError("the validity interval must be nonempty")


def _visible_input(fixture: dict[str, Any], cutoff: int) -> dict[str, list[dict[str, Any]]]:
    """Validate enough metadata to decide visibility, then deduplicate rows."""
    if not isinstance(fixture, dict):
        raise ValueError("fixture must be an object")
    if set(fixture) - set(FAMILIES):
        raise ValueError("unsupported fixture collection")
    visible: dict[str, list[dict[str, Any]]] = {}
    for family in FAMILIES:
        rows = fixture.get(family, [])
        if not isinstance(rows, list):
            raise ValueError(f"{family} must be an array")
        unique: dict[str, dict[str, Any]] = {}
        for row in rows:
            if not isinstance(row, dict):
                raise ValueError(f"{family} rows must be objects")
            load = _integer(_field(row, "loaded_at"), "loaded_at")
            if load > cutoff:
                continue
            if set(row) != FIELDS[family]:
                raise ValueError(f"{family} row fields differ from the contract")
            try:
                encoded = json.dumps(row, sort_keys=True, ensure_ascii=False, allow_nan=False)
            except (ValueError, TypeError) as error:
                raise ValueError("invalid input payload") from error
            unique[encoded] = dict(row)
        visible[family] = list(unique.values())
    return visible


def _reject_duplicate(keys: dict[Any, Any], key: Any, value: Any, label: str) -> None:
    if key in keys and keys[key] != value:
        raise ValueError(f"conflicting {label}")
    keys[key] = value


class NormalizedReference:
    """An isolated ClickHouse database for one requested knowledge cutoff.

    MergeTree ordering is not a uniqueness or foreign-key constraint.  Those
    ingestion rules are checked explicitly below before conflicting rows can
    reach SQL version selection.  Exact redelivery is collapsed before insert.
    """

    def __init__(self, fixture: dict[str, Any], cutoff: int):
        self.cutoff = _integer(cutoff, "cutoff")
        self.connection = CHRuntime(label="reference")
        self.entities: dict[str, dict[str, Any]] = {}
        self.events: dict[str, dict[str, Any]] = {}
        try:
            for statement in SCHEMA:
                self.connection.execute(statement)
            self._load(_visible_input(fixture, cutoff))
        except KeyError as error:
            self.connection.close()
            raise ValueError(f"invalid relational input: {error}") from error
        except Exception:
            self.connection.close()
            raise

    def close(self) -> None:
        self.connection.close()

    @staticmethod
    def _provenance(row: dict[str, Any]) -> None:
        _string(_field(row, "record_source"), "record_source")

    def _reference(self, identifier: Any, allowed: set[str], at: int) -> dict[str, Any]:
        key = _string(identifier, "entity reference")
        row = self.entities.get(key)
        if row is None or row["kind"] not in allowed:
            raise ValueError("missing entity or reference to another kind")
        if row["loaded_at"] > at:
            raise ValueError("reference predates referenced entity")
        return row

    def _load(self, visible: dict[str, list[dict[str, Any]]]) -> None:
        business: dict[tuple[str, str, str], str] = {}
        for row in visible["entities"]:
            for name in ("id", "kind", "source", "business_key"):
                _string(_field(row, name), name)
            self._provenance(row)
            if row["kind"] not in KINDS:
                raise ValueError("unsupported entity kind")
            _reject_duplicate(self.entities, row["id"], row, "entity identity")
            _reject_duplicate(business, (row["kind"], row["source"], row["business_key"]),
                              row["id"], "source business identity")
        self.connection.insert("entities",
                               ["id", "kind", "source", "business_key", "loaded_at", "record_source"],
                               list(self.entities.values()))
        event_business: dict[tuple[str, str], str] = {}
        for row in visible["events"]:
            for name in ("id", "source", "business_key", "evidence"):
                _string(_field(row, name), name)
            self._provenance(row)
            _integer(_field(row, "occurred_at"), "occurred_at")
            account = self._reference(_field(row, "account_id"), {"account"}, row["loaded_at"])
            if account["source"] != row["source"]:
                raise ValueError("event and account source mismatch")
            object_id = _field(row, "object_id")
            if object_id is not None:
                obj = self._reference(object_id, OBJECT_KINDS, row["loaded_at"])
                if obj["source"] != row["source"]:
                    raise ValueError("event and object source mismatch")
            _reject_duplicate(self.events, row["id"], row, "event identity")
            _reject_duplicate(event_business, (row["source"], row["business_key"]),
                              row["id"], "event business identity")
        self.connection.insert("events",
                               ["id", "source", "business_key", "account_id", "object_id", "occurred_at",
                                "loaded_at", "record_source", "evidence"], list(self.events.values()))
        memberships: dict[str, dict[str, Any]] = {}
        membership_pairs: dict[tuple[str, str], str] = {}
        for row in visible["memberships"]:
            _string(_field(row, "membership_id"), "membership_id")
            self._provenance(row)
            self._reference(_field(row, "person_id"), {"person"}, row["loaded_at"])
            self._reference(_field(row, "project_id"), {"project"}, row["loaded_at"])
            _reject_duplicate(memberships, row["membership_id"], row, "membership identity")
            _reject_duplicate(membership_pairs, (row["person_id"], row["project_id"]),
                              row["membership_id"], "membership link identity")
        self.connection.insert("memberships",
                               ["membership_id", "person_id", "project_id", "loaded_at", "record_source"],
                               list(memberships.values()))
        for family, left, right, left_kinds, right_kind, relation, versions in (
            ("account_episodes", "account_id", "person_id", {"account"}, "person",
             "account_assignments", "account_assignment_versions"),
            ("project_episodes", "object_id", "project_id", OBJECT_KINDS, "project",
             "project_assignments", "project_assignment_versions"),
        ):
            identities: dict[str, tuple[str, str]] = {}
            revisions: dict[tuple[str, int], dict[str, Any]] = {}
            for row in visible[family]:
                _string(_field(row, "episode_id"), "episode_id")
                _string(_field(row, "evidence"), "evidence")
                self._provenance(row)
                _boolean(_field(row, "retracted"), "retracted")
                _interval(row)
                self._reference(_field(row, left), left_kinds, row["loaded_at"])
                self._reference(_field(row, right), {right_kind}, row["loaded_at"])
                _reject_duplicate(identities, row["episode_id"], (row[left], row[right]), "episode endpoints")
                _reject_duplicate(revisions, (row["episode_id"], row["loaded_at"]), row, "episode version")
            self.connection.insert(relation, ["episode_id", left, right],
                                   [(identifier, *endpoints) for identifier, endpoints in identities.items()])
            self.connection.insert(versions,
                                   ["episode_id", "valid_from", "valid_to", "loaded_at", "retracted", "record_source", "evidence"],
                                   [(row["episode_id"], row["valid_from"], row["valid_to"], row["loaded_at"],
                                     int(row["retracted"]), row["record_source"], row["evidence"])
                                    for row in revisions.values()])
        self._load_claims(visible)

    def _load_claims(self, visible: dict[str, list[dict[str, Any]]]) -> None:
        for family, target_kind in (("actor_claims", "person"), ("project_claims", "project")):
            identities: dict[str, tuple[Any, ...]] = {}
            revisions: dict[tuple[str, int], dict[str, Any]] = {}
            for row in visible[family]:
                for name in ("claim_id", "event_id", "target_id", "kind", "meaning", "evidence"):
                    _string(_field(row, name), name)
                self._provenance(row)
                _boolean(_field(row, "retracted"), "retracted")
                event = self.events.get(row["event_id"])
                if event is None or event["loaded_at"] > row["loaded_at"]:
                    raise ValueError("claim predates or lacks its event")
                self._reference(row["target_id"], {target_kind}, row["loaded_at"])
                if row["kind"] not in {"source", "derived", "legacy"}:
                    raise ValueError("unsupported claim kind")
                meanings = {"actor"} if family == "actor_claims" else {"declared_project", "object_project"}
                if row["meaning"] not in meanings:
                    raise ValueError("claim meaning incompatible with family")
                knowledge = _field(row, "knowledge_cutoff")
                rule = _field(row, "rule_version")
                if row["kind"] == "derived":
                    _integer(knowledge, "knowledge_cutoff")
                    if knowledge > row["loaded_at"]:
                        raise ValueError("claim refers to future knowledge")
                    required = "account_history_v1" if family == "actor_claims" else "object_history_v1"
                    if rule != required or (family == "project_claims" and row["meaning"] != "object_project"):
                        raise ValueError("unsupported derivation rule or meaning")
                elif knowledge is not None or rule is not None:
                    raise ValueError("source/legacy claim must not carry a derivation cutoff/rule")
                core = tuple(row[name] for name in (
                    "event_id", "target_id", "kind", "meaning", "knowledge_cutoff", "rule_version"))
                _reject_duplicate(identities, row["claim_id"], core, "claim identity")
                _reject_duplicate(revisions, (row["claim_id"], row["loaded_at"]), row, "claim version")
            self.connection.insert("claims",
                                   ["family", "claim_id", "event_id", "target_id", "kind", "meaning", "knowledge_cutoff", "rule_version"],
                                   [(family, identifier, *core) for identifier, core in identities.items()])
            self.connection.insert("claim_versions",
                                   ["family", "claim_id", "loaded_at", "retracted", "record_source", "evidence"],
                                   [(family, row["claim_id"], row["loaded_at"], int(row["retracted"]),
                                     row["record_source"], row["evidence"]) for row in revisions.values()])

    @staticmethod
    def _status(candidates: list[str]) -> str:
        return "unknown" if not candidates else "unique" if len(candidates) == 1 else "ambiguous"

    def _mapping(self, family: str, subject: str | None, occurred_at: int, cutoff: int) -> dict[str, Any]:
        if subject is None:
            return {"status": "unknown", "candidates": [], "selected_versions": []}
        if family == "actor":
            assignments, versions, left, target = (
                "account_assignments", "account_assignment_versions", "account_id", "person_id")
        else:
            assignments, versions, left, target = (
                "project_assignments", "project_assignment_versions", "object_id", "project_id")
        # The aggregate selects only a revision key.  Nullable payload columns
        # are fetched from the matching row, never through argMax (which can
        # skip NULL values).  Conflicting equal-time keys are rejected at load.
        sql = f"""
          SELECT v.episode_id AS episode_id, a.{target} AS target_id,
                 v.valid_from AS valid_from, v.valid_to AS valid_to,
                 v.loaded_at AS loaded_at, v.retracted AS retracted,
                 v.record_source AS record_source, v.evidence AS evidence,
                 CASE WHEN v.retracted=0
                       AND (v.valid_from IS NULL OR v.valid_from<={sql_literal(occurred_at)})
                       AND (v.valid_to IS NULL OR {sql_literal(occurred_at)}<v.valid_to)
                      THEN 1 ELSE 0 END AS applies
          FROM {assignments} AS a
          INNER ALL JOIN {versions} AS v ON a.episode_id=v.episode_id
          INNER ALL JOIN (
              SELECT episode_id, max(loaded_at) AS latest_loaded_at
              FROM {versions}
              WHERE loaded_at<={sql_literal(cutoff)}
              GROUP BY episode_id
          ) AS latest
            ON v.episode_id=latest.episode_id AND v.loaded_at=latest.latest_loaded_at
          WHERE a.{left}={sql_literal(subject)}
        """
        selected = []
        for db_row in self.connection.query(sql + " ORDER BY episode_id"):
            row = dict(db_row)
            row["retracted"], row["applies"] = bool(row["retracted"]), bool(row["applies"])
            selected.append(row)
        # Candidate selection and deduplication are also executed by ClickHouse.
        candidates = [row["target_id"] for row in self.connection.query(
            f"SELECT DISTINCT target_id FROM ({sql}) WHERE applies=1 ORDER BY target_id")]
        return {"status": self._status(candidates), "candidates": candidates, "selected_versions": selected}

    def _claims(self, event: dict[str, Any], family: str, current: dict[str, Any]) -> list[dict[str, Any]]:
        sql = f"""
          SELECT c.claim_id AS claim_id, c.event_id AS event_id, c.target_id AS target_id,
                 c.kind AS kind, c.meaning AS meaning, c.knowledge_cutoff AS knowledge_cutoff,
                 c.rule_version AS rule_version, v.loaded_at AS loaded_at,
                 v.record_source AS record_source, v.evidence AS evidence
          FROM claims AS c INNER ALL JOIN claim_versions AS v
            ON c.family=v.family AND c.claim_id=v.claim_id
          INNER ALL JOIN (
              SELECT family, claim_id, max(loaded_at) AS latest_loaded_at
              FROM claim_versions
              WHERE loaded_at<={sql_literal(self.cutoff)}
              GROUP BY family, claim_id
          ) AS latest ON v.family=latest.family AND v.claim_id=latest.claim_id
                        AND v.loaded_at=latest.latest_loaded_at
          WHERE c.family={sql_literal(family)} AND c.event_id={sql_literal(event['id'])}
            AND v.retracted=0
          ORDER BY c.claim_id
        """
        output = []
        for db_row in self.connection.query(sql):
            claim = dict(db_row)
            if claim["kind"] == "legacy":
                assessment, basis, diagnostic = None, None, "unqualified"
            elif claim["kind"] == "source" and claim["meaning"] == "declared_project":
                assessment, basis, diagnostic = None, None, "separate_meaning"
            elif claim["kind"] == "derived":
                assessment = claim["knowledge_cutoff"]
                subject = event["account_id"] if family == "actor_claims" else event["object_id"]
                which = "actor" if family == "actor_claims" else "project"
                basis = [] if event["loaded_at"] > assessment else self._mapping(
                    which, subject, event["occurred_at"], assessment)["candidates"]
                diagnostic = "supported" if basis == [claim["target_id"]] else "unsupported"
            else:
                assessment, basis = self.cutoff, current["candidates"]
                if not basis:
                    diagnostic = "unknown"
                elif basis == [claim["target_id"]]:
                    diagnostic = "agrees"
                elif claim["target_id"] in basis:
                    diagnostic = "ambiguous"
                elif len(basis) > 1:
                    diagnostic = "not_in_context"
                else:
                    diagnostic = "disagrees"
            claim.update(assessment_cutoff=assessment, basis_candidates=basis, diagnostic=diagnostic)
            output.append(claim)
        return output

    def result(self) -> dict[str, Any]:
        output = []
        for db_row in self.connection.query(
                f"SELECT * FROM events WHERE loaded_at<={sql_literal(self.cutoff)} ORDER BY id"):
            event = dict(db_row)
            actor = self._mapping("actor", event["account_id"], event["occurred_at"], self.cutoff)
            project = self._mapping("project", event["object_id"], event["occurred_at"], self.cutoff)
            actor_claims = self._claims(event, "actor_claims", actor)
            project_claims = self._claims(event, "project_claims", project)
            declared_claims = [c for c in project_claims if c["kind"] == "source" and c["meaning"] == "declared_project"]
            declared = sorted({c["target_id"] for c in declared_claims})
            row = {name: event[name] for name in ("source", "business_key", "occurred_at", "loaded_at", "record_source", "evidence")}
            row.update(
                event_id=event["id"], observed={"account_id": event["account_id"], "object_id": event["object_id"]},
                actor=actor,
                project={"object_context": project,
                         "declared": {"status": self._status(declared), "candidates": declared,
                                      "claim_ids": sorted(c["claim_id"] for c in declared_claims)}},
                actor_claims=actor_claims, project_claims=project_claims,
            )
            output.append(row)
        return {"cutoff": self.cutoff, "events": output}


def evaluate_fixture(fixture: dict[str, Any], cutoff: int) -> dict[str, Any]:
    reference = NormalizedReference(fixture, cutoff)
    try:
        return reference.result()
    finally:
        reference.close()

