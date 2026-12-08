"""Executable, bounded H/L/S model for the article's semantic checks.

The bounded semantic schema is executed by ClickHouse (embedded chDB by
default, or CH_URL). Times are signed Int64 UTC seconds. Entity/event handles
are exact strings, not production UInt64 hashes. The original physical DDL is
executed by a separate gate. This module is not an ETL or performance benchmark.
"""
from __future__ import annotations

import json
from typing import Any

from ch_runtime import CHRuntime, sql_literal


ENTITY_KINDS = ("person", "project", "account", "repository", "stream_topic", "task_card")
OBJECT_KINDS = ("repository", "stream_topic", "task_card")
COLLECTIONS = ("entities", "events", "memberships", "account_episodes", "project_episodes",
               "actor_claims", "project_claims")
ENTITY_FIELDS = {"id", "kind", "source", "business_key", "loaded_at", "record_source"}
EVENT_FIELDS = {"id", "source", "business_key", "account_id", "object_id", "occurred_at",
                "loaded_at", "record_source", "evidence"}
MEMBERSHIP_FIELDS = {"membership_id", "person_id", "project_id", "loaded_at", "record_source"}
EPISODE_FIELDS = {"episode_id", "valid_from", "valid_to", "loaded_at", "retracted",
                  "record_source", "evidence"}
CLAIM_FIELDS = {"claim_id", "event_id", "target_id", "kind", "meaning", "knowledge_cutoff",
                "rule_version", "loaded_at", "retracted", "record_source", "evidence"}


def _text(value: Any, name: str) -> str:
    if not isinstance(value, str) or not value:
        raise ValueError(f"{name} must be a nonempty string")
    return value


def _integer(value: Any, name: str) -> int:
    if type(value) is not int or not -(2**63) <= value < 2**63:
        raise ValueError(f"{name} must be a signed int64 integer")
    return value


def _fields(row: dict, expected: set[str], label: str) -> None:
    if set(row) != expected:
        raise ValueError(f"{label}: fields differ from the contract")


def _visible(fixture: dict, collection: str, cutoff: int) -> list[dict]:
    rows = fixture.get(collection, [])
    if not isinstance(rows, list):
        raise ValueError(f"{collection} must be an array")
    result = []
    for row in rows:
        if not isinstance(row, dict):
            raise ValueError(f"{collection} rows must be objects")
        loaded = _integer(row.get("loaded_at"), "loaded_at")
        if loaded <= cutoff:
            result.append(dict(row))
    return result


def _deduplicate(rows: list[dict], fields: tuple[str, ...], label: str) -> list[dict]:
    seen = {}
    for row in rows:
        key = tuple(row[field] for field in fields)
        if key in seen and seen[key] != row:
            raise ValueError(f"conflicting {label} identity/version")
        seen[key] = row
    return list(seen.values())


def _link_key(kind: str, *handles: str) -> str:
    # An injective serialization for this demonstrator; no hash collision claim.
    return json.dumps([kind, *handles], ensure_ascii=False, separators=(",", ":"))


def _status(candidates: list[str]) -> str:
    return "unknown" if not candidates else "unique" if len(candidates) == 1 else "ambiguous"


class DVStore:
    """Load the visible prefix into H/L/S tables and resolve it using SQL.

    All referenced rows must have been available no later than their dependent
    row. Future payload is ignored; row shape and integer loaded_at must still
    permit visibility determination. The connection is exposed for inspection.
    """

    def __init__(self, fixture: dict, cutoff: int):
        self.cutoff = _integer(cutoff, "cutoff")
        if not isinstance(fixture, dict) or set(fixture) - set(COLLECTIONS):
            raise ValueError("unknown fixture collection")
        self.rows = {name: _visible(fixture, name, cutoff) for name in COLLECTIONS}
        self._validate()
        self.connection = CHRuntime(label="dv_model")
        self._columns: dict[str, list[str]] = {}
        self._pending: dict[str, list[tuple]] = {}
        self._loaded_links: dict[str, set[str]] = {}
        try:
            self._schema()
            self._load()
        except Exception:
            self.connection.close()
            raise

    def close(self) -> None:
        self.connection.close()

    def _ref(self, handle: Any, kinds: tuple[str, ...], loaded_at: int) -> dict:
        _text(handle, "entity reference")
        row = self.entities.get(handle)
        if row is None or row["kind"] not in kinds or row["loaded_at"] > loaded_at:
            raise ValueError("missing, incorrectly typed, or not-yet-visible entity reference")
        return row

    def _validate(self) -> None:
        for row in self.rows["entities"]:
            _fields(row, ENTITY_FIELDS, "entity")
            for field in ("id", "source", "business_key", "record_source"):
                _text(row[field], field)
            if row["kind"] not in ENTITY_KINDS:
                raise ValueError("unsupported entity kind")
        self.rows["entities"] = _deduplicate(self.rows["entities"], ("id",), "entity")
        self.entities = {row["id"]: row for row in self.rows["entities"]}
        natural = {}
        for row in self.rows["entities"]:
            key = (row["kind"], row["source"], row["business_key"])
            if key in natural and natural[key] != row["id"]:
                raise ValueError("one business identity has multiple entity handles")
            natural[key] = row["id"]

        for row in self.rows["events"]:
            _fields(row, EVENT_FIELDS, "event")
            for field in ("id", "source", "business_key", "record_source", "evidence"):
                _text(row[field], field)
            _integer(row["occurred_at"], "occurred_at")
            account = self._ref(row["account_id"], ("account",), row["loaded_at"])
            if account["source"] != row["source"]:
                raise ValueError("event/account source namespace mismatch")
            if row["object_id"] is not None:
                obj = self._ref(row["object_id"], OBJECT_KINDS, row["loaded_at"])
                if obj["source"] != row["source"]:
                    raise ValueError("event/object source namespace mismatch")
        self.rows["events"] = _deduplicate(self.rows["events"], ("id",), "event")
        self.events = {row["id"]: row for row in self.rows["events"]}
        natural = {}
        for row in self.rows["events"]:
            key = (row["source"], row["business_key"])
            if key in natural and natural[key] != row["id"]:
                raise ValueError("one event business identity has multiple handles")
            natural[key] = row["id"]

        for row in self.rows["memberships"]:
            _fields(row, MEMBERSHIP_FIELDS, "membership")
            for field in ("membership_id", "record_source"):
                _text(row[field], field)
            self._ref(row["person_id"], ("person",), row["loaded_at"])
            self._ref(row["project_id"], ("project",), row["loaded_at"])
        self.rows["memberships"] = _deduplicate(self.rows["memberships"], ("membership_id",), "membership")
        pairs = {}
        for row in self.rows["memberships"]:
            pair = (row["person_id"], row["project_id"])
            if pair in pairs and pairs[pair] != row["membership_id"]:
                raise ValueError("one membership pair has multiple link handles")
            pairs[pair] = row["membership_id"]

        for family, left, right, left_kinds, right_kind in (
            ("account_episodes", "account_id", "person_id", ("account",), "person"),
            ("project_episodes", "object_id", "project_id", OBJECT_KINDS, "project"),
        ):
            identities = {}
            for row in self.rows[family]:
                _fields(row, EPISODE_FIELDS | {left, right}, family)
                for field in ("episode_id", "record_source", "evidence"):
                    _text(row[field], field)
                self._ref(row[left], left_kinds, row["loaded_at"])
                self._ref(row[right], (right_kind,), row["loaded_at"])
                if type(row["retracted"]) is not bool:
                    raise ValueError("retracted must be boolean")
                for field in ("valid_from", "valid_to"):
                    if row[field] is not None:
                        _integer(row[field], field)
                if row["valid_from"] is not None and row["valid_to"] is not None and row["valid_from"] >= row["valid_to"]:
                    raise ValueError("empty or reversed validity interval")
                endpoints = (row[left], row[right])
                if row["episode_id"] in identities and identities[row["episode_id"]] != endpoints:
                    raise ValueError("episode endpoints are immutable")
                identities[row["episode_id"]] = endpoints
            self.rows[family] = _deduplicate(self.rows[family], ("episode_id", "loaded_at"), family)

        for family, target_kind in (("actor_claims", "person"), ("project_claims", "project")):
            identities = {}
            for row in self.rows[family]:
                _fields(row, CLAIM_FIELDS, family)
                for field in ("claim_id", "event_id", "record_source", "evidence"):
                    _text(row[field], field)
                event = self.events.get(row["event_id"])
                if event is None or event["loaded_at"] > row["loaded_at"]:
                    raise ValueError("claim event was not available at claim load")
                self._ref(row["target_id"], (target_kind,), row["loaded_at"])
                if row["kind"] not in ("source", "derived", "legacy"):
                    raise ValueError("unsupported claim kind")
                meanings = ("actor",) if family == "actor_claims" else ("declared_project", "object_project")
                if row["meaning"] not in meanings or type(row["retracted"]) is not bool:
                    raise ValueError("invalid claim meaning or retraction")
                if row["kind"] == "derived":
                    cutoff = _integer(row["knowledge_cutoff"], "knowledge_cutoff")
                    rule = "account_history_v1" if family == "actor_claims" else "object_history_v1"
                    if cutoff > row["loaded_at"] or row["rule_version"] != rule or row["meaning"] == "declared_project":
                        raise ValueError("invalid derivation basis")
                elif row["knowledge_cutoff"] is not None or row["rule_version"] is not None:
                    raise ValueError("source/legacy claim cannot assert a derivation basis")
                core = tuple(row[field] for field in ("event_id", "target_id", "kind", "meaning", "knowledge_cutoff", "rule_version"))
                if row["claim_id"] in identities and identities[row["claim_id"]] != core:
                    raise ValueError("claim identity and derivation basis are immutable")
                identities[row["claim_id"]] = core
            self.rows[family] = _deduplicate(self.rows[family], ("claim_id", "loaded_at"), family)

    def _schema(self) -> None:
        # MergeTree keys are sorting keys, not UNIQUE/FK constraints. _validate()
        # is the explicit ingestion contract. All actual tables retain versions.
        provenance = [("load_dt", "Int64"), ("record_source", "LowCardinality(String)")]

        def create(table: str, fields: list[tuple[str, str]], order: str) -> None:
            self._columns[table] = [name for name, _ in fields]
            self.connection.execute("CREATE TABLE " + table + " (" +
                ", ".join(name + " " + kind for name, kind in fields) +
                ") ENGINE=MergeTree ORDER BY (" + order + ")")

        def episode(table: str) -> None:
            create(table, [("link_hk", "String"), ("episode_id", "String"),
                   ("valid_from", "Nullable(Int64)"), ("valid_to", "Nullable(Int64)"),
                   ("load_dt", "Int64"), ("is_retracted", "Bool"),
                   ("record_source", "LowCardinality(String)"), ("source_ref", "String")],
                   "link_hk,episode_id,load_dt")

        create("h_platform", [("platform_hk", "String"), ("platform_code", "String")] + provenance, "platform_hk")
        for kind in ("person", "project"):
            create("h_" + kind, [(kind + "_hk", "String"), (kind + "_bk", "String")] + provenance, kind + "_hk")
        create("h_platform_account", [("account_hk", "String"), ("platform_hk", "String"),
               ("account_bk", "String")] + provenance, "platform_hk,account_hk")
        create("h_activity_event", [("activity_event_hk", "String"), ("platform_hk", "String"),
               ("source_event_bk", "String")] + provenance, "platform_hk,activity_event_hk")
        create("s_activity_event_attributes", [("activity_event_hk", "String"), ("event_ts", "Int64")] +
               provenance, "activity_event_hk,load_dt")
        create("l_activity_account", [("link_hk", "String"), ("activity_event_hk", "String"),
               ("account_hk", "String")] + provenance + [("source_ref", "String")], "activity_event_hk,link_hk")
        create("l_person_platform_account", [("link_hk", "String"), ("person_hk", "String"),
               ("account_hk", "String")] + provenance, "account_hk,person_hk,link_hk")
        episode("s_person_platform_account_episode")
        create("l_person_project", [("link_hk", "String"), ("person_hk", "String"),
               ("project_hk", "String")] + provenance, "person_hk,project_hk,link_hk")
        create("l_activity_actor", [("link_hk", "String"), ("activity_event_hk", "String"),
               ("person_hk", "String"), ("account_hk", "String")] + provenance, "activity_event_hk,link_hk")
        create("l_activity_project", [("link_hk", "String"), ("activity_event_hk", "String"),
               ("project_hk", "String")] + provenance, "activity_event_hk,link_hk")
        for kind in OBJECT_KINDS:
            key = kind + "_hk"
            create("h_" + kind, [(key, "String"), ("platform_hk", "String"),
                   ("object_bk", "String")] + provenance, "platform_hk," + key)
            create("l_activity_" + kind, [("link_hk", "String"), ("activity_event_hk", "String"),
                   (key, "String")] + provenance, "activity_event_hk,link_hk")
            create("l_project_" + kind, [("link_hk", "String"), ("project_hk", "String"),
                   (key, "String")] + provenance, key + ",project_hk,link_hk")
            episode("s_project_" + kind + "_episode")
        for kind in ("actor", "project"):
            create("s_activity_" + kind + "_assertion", [("link_hk", "String"), ("assertion_id", "String"),
                   ("claim_kind", "LowCardinality(String)"), ("relation_meaning", "LowCardinality(String)"),
                   ("knowledge_cutoff", "Nullable(Int64)"), ("rule_version", "Nullable(String)"),
                   ("load_dt", "Int64"), ("is_retracted", "Bool"),
                   ("record_source", "LowCardinality(String)"), ("source_ref", "String")],
                   "link_hk,assertion_id,load_dt")

    def _insert(self, table: str, values: tuple, ignore: bool = False) -> None:
        # A relationship Link is registered at its first observed load. Its
        # immutable endpoints have already been checked; later versions go to S.
        if ignore:
            seen = self._loaded_links.setdefault(table, set())
            if values[0] in seen:
                return
            seen.add(values[0])
        self._pending.setdefault(table, []).append(values)

    def _load(self) -> None:
        platforms = {}
        for row in self.rows["entities"]:
            if row["kind"] not in ("person", "project"):
                platforms[row["source"]] = min(platforms.get(row["source"], row["loaded_at"]), row["loaded_at"])
        for source, loaded in sorted(platforms.items()):
            self._insert("h_platform", (source, source, loaded, source))
        for row in sorted(self.rows["entities"], key=lambda x: x["id"]):
            kind = row["kind"]
            if kind in ("person", "project"):
                qualified = json.dumps([row["source"], row["business_key"]], ensure_ascii=False)
                values = (row["id"], qualified, row["loaded_at"], row["record_source"])
            else:
                values = (row["id"], row["source"], row["business_key"], row["loaded_at"], row["record_source"])
            self._insert("h_platform_account" if kind == "account" else "h_" + kind, values)
        for row in sorted(self.rows["events"], key=lambda x: x["id"]):
            self._insert("h_activity_event", (row["id"], row["source"], row["business_key"], row["loaded_at"], row["record_source"]))
            self._insert("s_activity_event_attributes", (row["id"], row["occurred_at"], row["loaded_at"], row["record_source"]))
            self._insert("l_activity_account", (_link_key("event_account", row["id"], row["account_id"]), row["id"],
                         row["account_id"], row["loaded_at"], row["record_source"], row["evidence"]))
            if row["object_id"] is not None:
                kind = self.entities[row["object_id"]]["kind"]
                self._insert("l_activity_" + kind, (_link_key("event_" + kind, row["id"], row["object_id"]),
                             row["id"], row["object_id"], row["loaded_at"], row["record_source"]))
        for row in self.rows["memberships"]:
            self._insert("l_person_project", (row["membership_id"], row["person_id"], row["project_id"],
                         row["loaded_at"], row["record_source"]))
        for family in ("account_episodes", "project_episodes"):
            for row in sorted(self.rows[family], key=lambda x: (x["loaded_at"], x["episode_id"])):
                if family == "account_episodes":
                    kind, target, source = "person_platform_account", row["person_id"], row["account_id"]
                else:
                    kind = "project_" + self.entities[row["object_id"]]["kind"]
                    target, source = row["project_id"], row["object_id"]
                link = _link_key(kind, target, source)
                self._insert("l_" + kind, (link, target, source, row["loaded_at"], row["record_source"]), ignore=True)
                self._insert("s_" + kind + "_episode", (link, row["episode_id"], row["valid_from"], row["valid_to"],
                             row["loaded_at"], int(row["retracted"]), row["record_source"], row["evidence"]))
        for family, kind in (("actor_claims", "actor"), ("project_claims", "project")):
            for row in sorted(self.rows[family], key=lambda x: (x["loaded_at"], x["claim_id"])):
                event = self.events[row["event_id"]]
                link = _link_key("event_" + kind, row["event_id"], row["target_id"], *([event["account_id"]] if kind == "actor" else []))
                values = (link, row["event_id"], row["target_id"])
                if kind == "actor":
                    values += (event["account_id"],)
                self._insert("l_activity_" + kind, values + (row["loaded_at"], row["record_source"]), ignore=True)
                self._insert("s_activity_" + kind + "_assertion", (link, row["claim_id"], row["kind"], row["meaning"],
                             row["knowledge_cutoff"], row["rule_version"], row["loaded_at"], int(row["retracted"]),
                             row["record_source"], row["evidence"]))
        for table, rows in self._pending.items():
            self.connection.insert(table, self._columns[table], rows)
        self._pending.clear()

    def _mapping(self, family: str, source_id: str | None, occurred_at: int, cutoff: int) -> dict:
        if source_id is None:
            return {"status": "unknown", "candidates": [], "selected_versions": []}
        if family == "actor":
            kind, source_column, target_column = "person_platform_account", "account_hk", "person_hk"
        else:
            object_kind = self.entities[source_id]["kind"]
            kind, source_column, target_column = "project_" + object_kind, object_kind + "_hk", "project_hk"
        # ClickHouse selects the latest visible payload with a window before
        # applying valid-time or retraction predicates. NULL payload is retained.
        cutoff_sql, time_sql = sql_literal(cutoff), sql_literal(occurred_at)
        rows = self.connection.query(f"""
          WITH ranked AS (
            SELECT *, row_number() OVER (
              PARTITION BY link_hk,episode_id ORDER BY load_dt DESC) AS version_rank
            FROM s_{kind}_episode WHERE load_dt<={cutoff_sql}
          )
          SELECT s.episode_id AS episode_id, l.{target_column} AS target_id,
                 s.valid_from AS valid_from, s.valid_to AS valid_to,
                 s.load_dt AS loaded_at, s.is_retracted AS retracted,
                 s.record_source AS record_source, s.source_ref AS evidence,
                 (s.is_retracted=0 AND
                   (s.valid_from IS NULL OR s.valid_from<={time_sql}) AND
                   (s.valid_to IS NULL OR {time_sql}<s.valid_to)) AS applies
          FROM ranked s INNER ALL JOIN l_{kind} l ON l.link_hk=s.link_hk
          WHERE s.version_rank=1 AND l.{source_column}={sql_literal(source_id)}
            AND l.load_dt<={cutoff_sql}
          ORDER BY s.episode_id
        """)
        versions, candidates = [], set()
        for raw in rows:
            row = dict(raw)
            row["retracted"] = bool(row["retracted"])
            row["applies"] = bool(row["applies"])
            if row["applies"]:
                candidates.add(row["target_id"])
            versions.append(row)
        ordered = sorted(candidates)
        return {"status": _status(ordered), "candidates": ordered, "selected_versions": versions}

    def _claims(self, family: str, event: dict, current_mapping: dict) -> list[dict]:
        kind = "actor" if family == "actor_claims" else "project"
        target = "person_hk" if kind == "actor" else "project_hk"
        cutoff_sql = sql_literal(self.cutoff)
        rows = self.connection.query(f"""
          WITH ranked AS (
            SELECT *, row_number() OVER (
              PARTITION BY link_hk,assertion_id ORDER BY load_dt DESC) AS version_rank
            FROM s_activity_{kind}_assertion WHERE load_dt<={cutoff_sql}
          )
          SELECT s.assertion_id AS claim_id,l.activity_event_hk AS event_id,l.{target} AS target_id,
                 s.claim_kind AS kind,s.relation_meaning AS meaning,
                 s.knowledge_cutoff AS knowledge_cutoff,s.rule_version AS rule_version,
                 s.load_dt AS loaded_at,s.record_source AS record_source,s.source_ref AS evidence
          FROM ranked s INNER ALL JOIN l_activity_{kind} l ON l.link_hk=s.link_hk
          WHERE l.activity_event_hk={sql_literal(event['event_id'])}
            AND l.load_dt<={cutoff_sql} AND s.version_rank=1 AND s.is_retracted=0
          ORDER BY s.assertion_id
        """)
        result = []
        for raw in rows:
            row = dict(raw)
            if row["kind"] == "legacy" or row["meaning"] == "declared_project":
                row.update(assessment_cutoff=None, basis_candidates=None,
                           diagnostic="unqualified" if row["kind"] == "legacy" else "separate_meaning")
            elif row["kind"] == "derived":
                cutoff = row["knowledge_cutoff"]
                source_id = event["observed"]["account_id" if kind == "actor" else "object_id"]
                basis = [] if event["loaded_at"] > cutoff else self._mapping(kind, source_id, event["occurred_at"], cutoff)["candidates"]
                row.update(assessment_cutoff=cutoff, basis_candidates=basis,
                           diagnostic="supported" if basis == [row["target_id"]] else "unsupported")
            else:
                basis = current_mapping["candidates"]
                if not basis:
                    diagnostic = "unknown"
                elif len(basis) == 1:
                    diagnostic = "agrees" if basis == [row["target_id"]] else "disagrees"
                else:
                    diagnostic = "ambiguous" if row["target_id"] in basis else "not_in_context"
                row.update(assessment_cutoff=self.cutoff, basis_candidates=basis, diagnostic=diagnostic)
            result.append(row)
        return result

    def evaluate(self) -> dict:
        rows = self.connection.query(f"""
          SELECT e.activity_event_hk AS event_id,e.platform_hk AS source,
                 e.source_event_bk AS business_key,s.event_ts AS occurred_at,
                 e.load_dt AS loaded_at,e.record_source AS record_source,
                 a.source_ref AS evidence,a.account_hk AS account_id
          FROM h_activity_event e
          INNER ALL JOIN s_activity_event_attributes s ON s.activity_event_hk=e.activity_event_hk
          INNER ALL JOIN l_activity_account a ON a.activity_event_hk=e.activity_event_hk
          WHERE e.load_dt<={sql_literal(self.cutoff)} ORDER BY e.activity_event_hk
        """)
        result = []
        for raw in rows:
            event = dict(raw)
            object_id = None
            for kind in OBJECT_KINDS:
                obj = self.connection.scalar(f"SELECT {kind}_hk FROM l_activity_{kind} "
                    f"WHERE activity_event_hk={sql_literal(event['event_id'])}")
                if obj is not None:
                    object_id = obj
            event["observed"] = {"account_id": event.pop("account_id"), "object_id": object_id}
            event["actor"] = self._mapping("actor", event["observed"]["account_id"], event["occurred_at"], self.cutoff)
            project_mapping = self._mapping("project", object_id, event["occurred_at"], self.cutoff)
            event["actor_claims"] = self._claims("actor_claims", event, event["actor"])
            event["project_claims"] = self._claims("project_claims", event, project_mapping)
            declared = [c for c in event["project_claims"] if c["kind"] == "source" and c["meaning"] == "declared_project"]
            candidates = sorted({c["target_id"] for c in declared})
            event["project"] = {"object_context": project_mapping, "declared": {
                "status": _status(candidates), "candidates": candidates,
                "claim_ids": sorted(c["claim_id"] for c in declared)}}
            result.append(event)
        return {"cutoff": self.cutoff, "events": result}


def evaluate_fixture(fixture: dict, cutoff: int) -> dict:
    """Evaluate one visible history prefix without retaining external state."""
    store = DVStore(fixture, cutoff)
    try:
        return store.evaluate()
    finally:
        store.close()
