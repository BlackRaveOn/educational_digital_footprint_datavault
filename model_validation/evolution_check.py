#!/usr/bin/env python3
"""Five executed structural scenarios on ClickHouse MergeTree tables.

This checks small, explicitly specified schemas, not a production ETL migration
or a performance benchmark. Both schemes retain identical observations/history.
Run from the repository root: python model_validation/evolution_check.py
"""

from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
import re
from collections import Counter
from datetime import datetime, timezone

from ch_runtime import CHRuntime, sql_literal
import sys


ROOT = Path(__file__).resolve().parents[1]
OLD_CUTOFF = 20
NEW_CUTOFF = 40


def table_spec(columns: str, sorting_key: str, unique=(), references=()) -> dict:
    fields = [tuple(column.strip().split(None, 1)) for column in columns.split(",")]
    return {"columns": fields, "sorting_key": sorting_key,
            "unique": unique, "references": references}


BASE_TABLES = {
    "dv": {
        "h_platform": table_spec(
            "platform_hk UInt64, platform_code String, load_dt Int64, record_source String",
            "platform_hk", (("platform_hk",), ("platform_code",))),
        "h_person": table_spec(
            "person_hk UInt64, person_bk String, load_dt Int64, record_source String",
            "person_hk", (("person_hk",), ("person_bk",))),
        "h_platform_account": table_spec(
            "account_hk UInt64, platform_hk UInt64, account_bk String, load_dt Int64, record_source String",
            "(platform_hk, account_hk)", (("account_hk",), ("platform_hk", "account_bk")),
            (("platform_hk", "h_platform", "platform_hk"),)),
        "h_repository": table_spec(
            "repository_hk UInt64, platform_hk UInt64, repository_bk String, load_dt Int64, record_source String",
            "(platform_hk, repository_hk)", (("repository_hk",), ("platform_hk", "repository_bk")),
            (("platform_hk", "h_platform", "platform_hk"),)),
        "h_activity_event": table_spec(
            "activity_event_hk UInt64, platform_hk UInt64, source_event_bk String, load_dt Int64, record_source String",
            "(platform_hk, activity_event_hk)", (("activity_event_hk",), ("platform_hk", "source_event_bk")),
            (("platform_hk", "h_platform", "platform_hk"),)),
        "s_platform_account_attributes": table_spec(
            "account_hk UInt64, profile_url String, load_dt Int64, record_source String",
            "(account_hk, load_dt)", (("account_hk", "load_dt"),),
            (("account_hk", "h_platform_account", "account_hk"),)),
        "s_activity_event_attributes": table_spec(
            "activity_event_hk UInt64, event_type String, event_ts Int64, load_dt Int64, record_source String",
            "(activity_event_hk, load_dt)", (("activity_event_hk", "load_dt"),),
            (("activity_event_hk", "h_activity_event", "activity_event_hk"),)),
        "l_activity_actor": table_spec(
            "link_hk UInt64, activity_event_hk UInt64, person_hk UInt64, account_hk UInt64, load_dt Int64, record_source String",
            "(activity_event_hk, person_hk, account_hk, link_hk)",
            (("link_hk",), ("activity_event_hk", "person_hk", "account_hk")),
            (("activity_event_hk", "h_activity_event", "activity_event_hk"),
             ("person_hk", "h_person", "person_hk"),
             ("account_hk", "h_platform_account", "account_hk"))),
        "l_activity_repository": table_spec(
            "link_hk UInt64, activity_event_hk UInt64, repository_hk UInt64, load_dt Int64, record_source String",
            "(activity_event_hk, repository_hk, link_hk)",
            (("link_hk",), ("activity_event_hk", "repository_hk")),
            (("activity_event_hk", "h_activity_event", "activity_event_hk"),
             ("repository_hk", "h_repository", "repository_hk"))),
    },
    "normalized": {
        "sources": table_spec(
            "source_id UInt64, source_code String, loaded_at Int64, record_source String",
            "source_id", (("source_id",), ("source_code",))),
        "persons": table_spec(
            "person_id UInt64, person_external_id String, loaded_at Int64, record_source String",
            "person_id", (("person_id",), ("person_external_id",))),
        "platform_accounts": table_spec(
            "account_id UInt64, source_id UInt64, account_external_id String, loaded_at Int64, record_source String",
            "(source_id, account_id)", (("account_id",), ("source_id", "account_external_id")),
            (("source_id", "sources", "source_id"),)),
        "repositories": table_spec(
            "repository_id UInt64, source_id UInt64, repository_external_id String, loaded_at Int64, record_source String",
            "(source_id, repository_id)", (("repository_id",), ("source_id", "repository_external_id")),
            (("source_id", "sources", "source_id"),)),
        "events": table_spec(
            "event_id UInt64, source_id UInt64, source_event_id String, event_type String, occurred_at Int64, loaded_at Int64, record_source String",
            "(source_id, event_id)", (("event_id",), ("source_id", "source_event_id")),
            (("source_id", "sources", "source_id"),)),
        "account_versions": table_spec(
            "account_id UInt64, profile_url String, loaded_at Int64, record_source String",
            "(account_id, loaded_at)", (("account_id", "loaded_at"),),
            (("account_id", "platform_accounts", "account_id"),)),
        "event_actors": table_spec(
            "event_id UInt64, person_id UInt64, account_id UInt64, loaded_at Int64, record_source String",
            "(event_id, person_id, account_id)", (("event_id", "person_id", "account_id"),),
            (("event_id", "events", "event_id"), ("person_id", "persons", "person_id"),
             ("account_id", "platform_accounts", "account_id"))),
        "event_repositories": table_spec(
            "event_id UInt64, repository_id UInt64, loaded_at Int64, record_source String",
            "(event_id, repository_id)", (("event_id", "repository_id"),),
            (("event_id", "events", "event_id"), ("repository_id", "repositories", "repository_id"))),
    },
}


EXTENSION_TABLES = {
    "new_attribute": {
        "dv": {"s_account_language": table_spec(
            "account_hk UInt64, preferred_language String, load_dt Int64, record_source String",
            "(account_hk, load_dt)", (("account_hk", "load_dt"),),
            (("account_hk", "h_platform_account", "account_hk"),))},
        "normalized": {"account_language_versions": table_spec(
            "account_id UInt64, preferred_language String, loaded_at Int64, record_source String",
            "(account_id, loaded_at)", (("account_id", "loaded_at"),),
            (("account_id", "platform_accounts", "account_id"),))},
    },
    "new_relationship": {
        "dv": {
            "l_person_repository_review": table_spec(
                "link_hk UInt64, person_hk UInt64, repository_hk UInt64, load_dt Int64, record_source String",
                "(person_hk, repository_hk, link_hk)", (("link_hk",), ("person_hk", "repository_hk")),
                (("person_hk", "h_person", "person_hk"), ("repository_hk", "h_repository", "repository_hk"))),
            "s_person_repository_review": table_spec(
                "link_hk UInt64, review_role String, is_active UInt8, load_dt Int64, record_source String",
                "(link_hk, load_dt)", (("link_hk", "load_dt"),),
                (("link_hk", "l_person_repository_review", "link_hk"),)),
        },
        "normalized": {
            "repository_reviewers": table_spec(
                "assignment_id UInt64, person_id UInt64, repository_id UInt64, loaded_at Int64, record_source String",
                "(person_id, repository_id, assignment_id)", (("assignment_id",), ("person_id", "repository_id")),
                (("person_id", "persons", "person_id"), ("repository_id", "repositories", "repository_id"))),
            "repository_reviewer_versions": table_spec(
                "assignment_id UInt64, review_role String, is_active UInt8, loaded_at Int64, record_source String",
                "(assignment_id, loaded_at)", (("assignment_id", "loaded_at"),),
                (("assignment_id", "repository_reviewers", "assignment_id"),)),
        },
    },
}


ALL_TABLES = {name: definition for model in BASE_TABLES.values() for name, definition in model.items()}
for extension in EXTENSION_TABLES.values():
    for model in extension.values():
        ALL_TABLES.update(model)


def create_table(db: CHRuntime, name: str, definition: dict) -> None:
    fields = ", ".join(f"{column} {kind}" for column, kind in definition["columns"])
    db.execute(f"CREATE TABLE {name} ({fields}) ENGINE = MergeTree ORDER BY {definition['sorting_key']}")


SCENARIOS = {
    "new_source": {
        "description": "New source instance with already represented account, repository and event types.",
        "new_tables": {"dv": [], "normalized": []},
    },
    "new_event_type": {
        "description": "New event_type value with exactly the existing common fields.",
        "new_tables": {"dv": [], "normalized": []},
    },
    "new_attribute": {
        "description": "New observed preferred_language attribute in a separate version table.",
        "new_tables": {"dv": ["s_account_language"],
                       "normalized": ["account_language_versions"]},
    },
    "new_relationship": {
        "description": "New participant-repository reviewer relation with versioned role and status.",
        "new_tables": {"dv": ["l_person_repository_review", "s_person_repository_review"],
                       "normalized": ["repository_reviewers", "repository_reviewer_versions"]},
    },
    "property_history": {
        "description": "Retain a second observed profile_url version; both fixtures are already version-capable.",
        "new_tables": {"dv": [], "normalized": []},
    },
}


def require(condition: bool, message: str) -> None:
    if not condition:
        raise RuntimeError(message)


def digest(value: object) -> str:
    return hashlib.sha256(json.dumps(value, ensure_ascii=False, sort_keys=True,
                                     separators=(",", ":")).encode("utf-8")).hexdigest()


def rows(db: CHRuntime, query: str, parameters: dict | None = None) -> list:
    for key, value in (parameters or {}).items():
        query = re.sub(rf":{re.escape(key)}\b", lambda _: sql_literal(value), query)
    return sorted([list(row.values()) for row in db.query(query)],
                  key=lambda row: json.dumps(row, ensure_ascii=False))


def insert(db: CHRuntime, table: str, values: tuple) -> None:
    columns = [name for name, _ in ALL_TABLES[table]["columns"]]
    db.insert(table, columns, [values])


def add_source(db: CHRuntime, model: str, key: int, code: str, loaded: int) -> None:
    insert(db, "h_platform" if model == "dv" else "sources", (key, code, loaded, "registry"))


def add_account(db: CHRuntime, model: str, key: int, source: int,
                loaded: int, record_source: str) -> None:
    insert(db, "h_platform_account" if model == "dv" else "platform_accounts",
           (key, source, "user-7", loaded, record_source))
    insert(db, "s_platform_account_attributes" if model == "dv" else "account_versions",
           (key, f"https://{record_source}/users/7", loaded, record_source))


def add_repository(db: CHRuntime, model: str, key: int, source: int,
                   loaded: int, record_source: str) -> None:
    insert(db, "h_repository" if model == "dv" else "repositories",
           (key, source, "repo-9", loaded, record_source))


def add_event(db: CHRuntime, model: str, key: int, source: int,
              external: str, event_type: str, occurred: int, loaded: int,
              record_source: str, person: int, account: int, repository: int) -> None:
    if model == "dv":
        insert(db, "h_activity_event", (key, source, external, loaded, record_source))
        insert(db, "s_activity_event_attributes", (key, event_type, occurred, loaded, record_source))
        insert(db, "l_activity_actor", (key, key, person, account, loaded, record_source))
        insert(db, "l_activity_repository", (key, key, repository, loaded, record_source))
    else:
        insert(db, "events", (key, source, external, event_type, occurred, loaded, record_source))
        insert(db, "event_actors", (key, person, account, loaded, record_source))
        insert(db, "event_repositories", (key, repository, loaded, record_source))


def make_fixture(model: str, scenario: str) -> CHRuntime:
    db = CHRuntime(label=f"evolution_{model}_{scenario}")
    try:
        for name, definition in BASE_TABLES[model].items():
            create_table(db, name, definition)
        for number, code in ((1, "gitlab-campus"), (2, "gitlab-lab")):
            add_source(db, model, number, code, 1)
            insert(db, "h_person" if model == "dv" else "persons",
                   (number, f"student-{number}", 1, "cabinet"))
            add_account(db, model, 100 + number, number, 2, code)
            add_repository(db, model, 300 + number, number, 2, code)
            add_event(db, model, 200 + number, number, "event-42", "commit_pushed",
                      5 + number, 10 + number, code, number, 100 + number, 300 + number)
        return db
    except Exception:
        db.close()
        raise


def table_definitions(db: CHRuntime) -> dict:
    result = {}
    metadata = db.query(
        "SELECT name,engine,engine_full,partition_key,sorting_key,primary_key "
        f"FROM system.tables WHERE database={sql_literal(db.database)} ORDER BY name")
    for item in metadata:
        name = item["name"]
        require(re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", name) is not None,
                "Unexpected table identifier")
        creation = db.query(f"SHOW CREATE TABLE {name}")
        require(len(creation) == 1 and len(creation[0]) == 1, f"Unexpected SHOW CREATE result for {name}")
        show_create = next(iter(creation[0].values()))
        columns = db.query(
            "SELECT name,type,position,default_kind,default_expression,is_in_primary_key,is_in_sorting_key "
            f"FROM system.columns WHERE database={sql_literal(db.database)} "
            f"AND table={sql_literal(name)} ORDER BY position")
        result[name] = {"system_tables": item, "system_columns": columns,
                        "show_create": show_create, "sql": " ".join(show_create.split())}
        require(item["engine"] == "MergeTree", f"{name}: unexpected actual engine {item['engine']}")
    return result


def table_rows(db: CHRuntime, definitions: dict) -> dict:
    return {name: rows(db, f"SELECT * FROM {name}") for name in definitions}


def validate_logical_integrity(db: CHRuntime, definitions: dict) -> dict:
    """Explicit query checks; MergeTree does not enforce UNIQUE or FOREIGN KEY."""
    uniqueness_checks, reference_checks = [], []
    for name in definitions:
        specification = ALL_TABLES[name]
        for columns in specification["unique"]:
            grouped = ", ".join(columns)
            violations = int(db.scalar(
                f"SELECT count() FROM (SELECT {grouped} FROM {name} "
                f"GROUP BY {grouped} HAVING count()>1)"))
            require(violations == 0, f"{name}: duplicate logical identity {columns}")
            uniqueness_checks.append({"table": name, "columns": list(columns), "violations": violations})
        for column, parent, parent_column in specification["references"]:
            violations = int(db.scalar(
                f"SELECT count() FROM {name} WHERE {column} NOT IN (SELECT {parent_column} FROM {parent})"))
            require(violations == 0, f"{name}: missing endpoint {column}")
            reference_checks.append({"table": name, "column": column, "parent": parent,
                                     "parent_column": parent_column, "violations": violations})
    return {"enforcement": "explicit SELECT validation; no uniqueness or foreign-key enforcement by MergeTree",
            "uniqueness_checks": uniqueness_checks, "reference_checks": reference_checks}


def canonical(db: CHRuntime, model: str, cutoff: int) -> dict:
    """Read observed facts and profile history at one knowledge cutoff in ClickHouse.

    Actor edges are explicitly stored fixture observations. No validity interval
    is inferred from a load timestamp. Each selected column has a unique alias.
    """
    if model == "dv":
        common = """WITH
 src AS (SELECT platform_hk AS id, platform_code AS code, load_dt AS ld, record_source AS rs FROM h_platform),
 p AS (SELECT person_hk AS id, person_bk AS bk, load_dt AS ld, record_source AS rs FROM h_person),
 a AS (SELECT account_hk AS id, platform_hk AS sid, account_bk AS bk, load_dt AS ld, record_source AS rs FROM h_platform_account),
 r AS (SELECT repository_hk AS id, platform_hk AS sid, repository_bk AS bk, load_dt AS ld, record_source AS rs FROM h_repository),
 ev AS (SELECT * FROM (
        SELECT *, row_number() OVER (PARTITION BY activity_event_hk ORDER BY load_dt DESC) AS version_rank
        FROM s_activity_event_attributes WHERE load_dt<=:k) WHERE version_rank=1),
 e AS (SELECT h.activity_event_hk AS id, h.platform_hk AS sid, h.source_event_bk AS bk,
       s.event_type AS et, s.event_ts AS ts, h.load_dt AS identity_ld, s.load_dt AS ld,
       h.record_source AS identity_rs, s.record_source AS rs
       FROM h_activity_event h JOIN ev s ON h.activity_event_hk=s.activity_event_hk),
 av AS (SELECT account_hk AS aid, profile_url AS val, load_dt AS ld, record_source AS rs FROM s_platform_account_attributes),
 ea AS (SELECT activity_event_hk AS eid, person_hk AS pid, account_hk AS aid, load_dt AS ld, record_source AS rs FROM l_activity_actor),
 er AS (SELECT activity_event_hk AS eid, repository_hk AS rid, load_dt AS ld, record_source AS rs FROM l_activity_repository)
"""
    else:
        common = """WITH
 src AS (SELECT source_id AS id, source_code AS code, loaded_at AS ld, record_source AS rs FROM sources),
 p AS (SELECT person_id AS id, person_external_id AS bk, loaded_at AS ld, record_source AS rs FROM persons),
 a AS (SELECT account_id AS id, source_id AS sid, account_external_id AS bk, loaded_at AS ld, record_source AS rs FROM platform_accounts),
 r AS (SELECT repository_id AS id, source_id AS sid, repository_external_id AS bk, loaded_at AS ld, record_source AS rs FROM repositories),
 e AS (SELECT event_id AS id, source_id AS sid, source_event_id AS bk, event_type AS et, occurred_at AS ts,
       loaded_at AS identity_ld, loaded_at AS ld, record_source AS identity_rs, record_source AS rs FROM events),
 av AS (SELECT account_id AS aid, profile_url AS val, loaded_at AS ld, record_source AS rs FROM account_versions),
 ea AS (SELECT event_id AS eid, person_id AS pid, account_id AS aid, loaded_at AS ld, record_source AS rs FROM event_actors),
 er AS (SELECT event_id AS eid, repository_id AS rid, loaded_at AS ld, record_source AS rs FROM event_repositories)
"""
    common = common.rstrip() + """,
 av_latest AS (SELECT aid,val,ld,rs FROM (
        SELECT *, row_number() OVER (PARTITION BY aid ORDER BY ld DESC) AS version_rank
        FROM av WHERE ld<=:k) WHERE version_rank=1)
"""
    queries = {
        "sources": "SELECT code,ld,rs FROM src WHERE ld<=:k",
        "persons": "SELECT bk,ld,rs FROM p WHERE ld<=:k",
        "accounts": "SELECT src.code AS source,a.bk AS business_key,a.ld AS loaded_at,a.rs AS record_source FROM a JOIN src ON a.sid=src.id WHERE a.ld<=:k AND src.ld<=:k",
        "repositories": "SELECT src.code AS source,r.bk AS business_key,r.ld AS loaded_at,r.rs AS record_source FROM r JOIN src ON r.sid=src.id WHERE r.ld<=:k AND src.ld<=:k",
        "events": "SELECT src.code AS source,e.bk AS business_key,e.et AS event_type,e.ts AS occurred_at,e.identity_ld AS identity_loaded_at,e.ld AS attribute_loaded_at,e.identity_rs AS identity_source,e.rs AS attribute_source FROM e JOIN src ON e.sid=src.id WHERE e.identity_ld<=:k AND e.ld<=:k AND src.ld<=:k",
        "actors": """SELECT es.code AS event_source,e.bk AS event_business_key,p.bk AS person_business_key,
 acs.code AS account_source,a.bk AS account_business_key,ea.ld AS loaded_at,ea.rs AS record_source
 FROM ea JOIN e ON ea.eid=e.id JOIN src es ON e.sid=es.id
 JOIN p ON ea.pid=p.id JOIN a ON ea.aid=a.id JOIN src acs ON a.sid=acs.id
 WHERE ea.ld<=:k AND e.identity_ld<=:k AND e.ld<=:k AND p.ld<=:k AND a.ld<=:k AND es.ld<=:k AND acs.ld<=:k""",
        "event_repositories": """SELECT es.code AS event_source,e.bk AS event_business_key,
 rs.code AS repository_source,r.bk AS repository_business_key,er.ld AS loaded_at,er.rs AS record_source
 FROM er JOIN e ON er.eid=e.id JOIN src es ON e.sid=es.id
 JOIN r ON er.rid=r.id JOIN src rs ON r.sid=rs.id
 WHERE er.ld<=:k AND e.identity_ld<=:k AND e.ld<=:k AND r.ld<=:k AND es.ld<=:k AND rs.ld<=:k""",
        "profile_versions": "SELECT src.code AS source,a.bk AS account_business_key,av.val AS profile_url,av.ld AS loaded_at,av.rs AS record_source FROM av JOIN a ON av.aid=a.id JOIN src ON a.sid=src.id WHERE av.ld<=:k AND a.ld<=:k AND src.ld<=:k",
        "profiles_as_of": """SELECT src.code AS source,a.bk AS account_business_key,
 v.val AS profile_url,v.ld AS loaded_at,v.rs AS record_source
 FROM av_latest v JOIN a ON v.aid=a.id JOIN src ON a.sid=src.id
 WHERE a.ld<=:k AND src.ld<=:k""",
    }
    result = {name: rows(db, common + query, {"k": cutoff}) for name, query in queries.items()}
    tables = table_definitions(db)
    lang_table = "s_account_language" if model == "dv" else "account_language_versions"
    if lang_table in tables:
        account = "account_hk" if model == "dv" else "account_id"
        loaded = "load_dt" if model == "dv" else "loaded_at"
        result["language_versions"] = rows(db, common + f"""SELECT src.code AS source,
 a.bk AS account_business_key,l.preferred_language AS language,
 l.{loaded} AS loaded_at,l.record_source AS record_source
 FROM {lang_table} l JOIN a ON l.{account}=a.id JOIN src ON a.sid=src.id
 WHERE l.{loaded}<=:k AND a.ld<=:k AND src.ld<=:k""", {"k": cutoff})
    else:
        result["language_versions"] = []
    review_table = "l_person_repository_review" if model == "dv" else "repository_reviewers"
    if review_table in tables:
        if model == "dv":
            fields = "x.person_hk", "x.repository_hk", "x.load_dt", "v.load_dt"
            join = "l_person_repository_review x JOIN s_person_repository_review v USING(link_hk)"
        else:
            fields = "x.person_id", "x.repository_id", "x.loaded_at", "v.loaded_at"
            join = "repository_reviewers x JOIN repository_reviewer_versions v USING(assignment_id)"
        person, repository, relation_load, version_load = fields
        result["review_versions"] = rows(db, common + f"""SELECT p.bk AS person_business_key,
 src.code AS source,r.bk AS repository_business_key,v.review_role AS review_role,
 v.is_active AS is_active,{relation_load} AS relation_loaded_at,
 {version_load} AS version_loaded_at,x.record_source AS relation_source,v.record_source AS version_source
 FROM {join} JOIN p ON {person}=p.id JOIN r ON {repository}=r.id JOIN src ON r.sid=src.id
 WHERE {relation_load}<=:k AND {version_load}<=:k AND p.ld<=:k AND r.ld<=:k AND src.ld<=:k""", {"k": cutoff})
    else:
        result["review_versions"] = []
    return result


def business_identities(db: CHRuntime, model: str) -> dict:
    if model == "dv":
        definitions = {
            "sources": "SELECT platform_hk,platform_code FROM h_platform",
            "persons": "SELECT person_hk,person_bk FROM h_person",
            "accounts": "SELECT account_hk,platform_hk,account_bk FROM h_platform_account",
            "repositories": "SELECT repository_hk,platform_hk,repository_bk FROM h_repository",
            "events": "SELECT activity_event_hk,platform_hk,source_event_bk FROM h_activity_event",
        }
    else:
        definitions = {
            "sources": "SELECT source_id,source_code FROM sources",
            "persons": "SELECT person_id,person_external_id FROM persons",
            "accounts": "SELECT account_id,source_id,account_external_id FROM platform_accounts",
            "repositories": "SELECT repository_id,source_id,repository_external_id FROM repositories",
            "events": "SELECT event_id,source_id,source_event_id FROM events",
        }
    return {name: rows(db, query) for name, query in definitions.items()}


def migrate(db: CHRuntime, model: str, scenario: str) -> None:
    if scenario in EXTENSION_TABLES:
        for name, definition in EXTENSION_TABLES[scenario][model].items():
            create_table(db, name, definition)
    if scenario == "new_source":
        add_source(db, model, 3, "gitlab-course", 30)
        add_account(db, model, 103, 3, 30, "gitlab-course")
        add_repository(db, model, 303, 3, 30, "gitlab-course")
        add_event(db, model, 203, 3, "event-42", "commit_pushed", 25, 31,
                  "gitlab-course", 1, 103, 303)
    elif scenario == "new_event_type":
        add_event(db, model, 204, 1, "merge-43", "merge_request_opened", 25, 30,
                  "gitlab-campus", 1, 101, 301)
    elif scenario == "new_attribute":
        insert(db, "s_account_language" if model == "dv" else "account_language_versions",
               (101, "ru-RU", 30, "gitlab-campus"))
    elif scenario == "new_relationship":
        insert(db, "l_person_repository_review" if model == "dv" else "repository_reviewers",
               (401, 2, 301, 30, "review-registry"))
        insert(db, "s_person_repository_review" if model == "dv" else "repository_reviewer_versions",
               (401, "reviewer", 1, 30, "review-registry"))
    elif scenario == "property_history":
        insert(db, "s_platform_account_attributes" if model == "dv" else "account_versions",
               (101, "https://gitlab-campus/members/7", 30, "gitlab-campus"))
    else:
        raise ValueError(scenario)


def check_expected_change(scenario: str, before: dict, after: dict) -> None:
    expected = {key: list(value) for key, value in before.items()}
    if scenario == "new_source":
        expected["sources"].append(["gitlab-course", 30, "registry"])
        expected["accounts"].append(["gitlab-course", "user-7", 30, "gitlab-course"])
        expected["repositories"].append(["gitlab-course", "repo-9", 30, "gitlab-course"])
        expected["events"].append(["gitlab-course", "event-42", "commit_pushed", 25, 31, 31, "gitlab-course", "gitlab-course"])
        expected["actors"].append(["gitlab-course", "event-42", "student-1", "gitlab-course", "user-7", 31, "gitlab-course"])
        expected["event_repositories"].append(["gitlab-course", "event-42", "gitlab-course", "repo-9", 31, "gitlab-course"])
        profile = ["gitlab-course", "user-7", "https://gitlab-course/users/7", 30, "gitlab-course"]
        expected["profile_versions"].append(profile)
        expected["profiles_as_of"].append(profile)
    elif scenario == "new_event_type":
        expected["events"].append(["gitlab-campus", "merge-43", "merge_request_opened", 25, 30, 30, "gitlab-campus", "gitlab-campus"])
        expected["actors"].append(["gitlab-campus", "merge-43", "student-1", "gitlab-campus", "user-7", 30, "gitlab-campus"])
        expected["event_repositories"].append(["gitlab-campus", "merge-43", "gitlab-campus", "repo-9", 30, "gitlab-campus"])
    elif scenario == "new_attribute":
        expected["language_versions"].append(["gitlab-campus", "user-7", "ru-RU", 30, "gitlab-campus"])
    elif scenario == "new_relationship":
        expected["review_versions"].append(["student-2", "gitlab-campus", "repo-9", "reviewer", 1, 30, 30, "review-registry", "review-registry"])
    elif scenario == "property_history":
        profile = ["gitlab-campus", "user-7", "https://gitlab-campus/members/7", 30, "gitlab-campus"]
        expected["profile_versions"].append(profile)
        expected["profiles_as_of"] = [row for row in expected["profiles_as_of"]
                                      if row[:2] != ["gitlab-campus", "user-7"]] + [profile]
    for key in expected:
        expected[key] = sorted(expected[key], key=lambda row: json.dumps(row, ensure_ascii=False))
    require(after == expected, f"{scenario}: actual canonical change differs from the explicit expected facts")


def source_inventory(relative_path: str) -> dict:
    source = ROOT / relative_path
    text = source.read_text(encoding="utf-8")
    cleaned = re.sub(r"--[^\n]*", "", text)
    declarations = {}
    for match in re.finditer(r"CREATE\s+TABLE\s+IF\s+NOT\s+EXISTS\s+([\w.]+)\s*\(", cleaned, re.I):
        name = match.group(1)
        depth = 1
        end = match.end()
        while end < len(cleaned) and depth:
            depth += (cleaned[end] == "(") - (cleaned[end] == ")")
            end += 1
        require(depth == 0, f"Unbalanced declaration: {name}")
        body = cleaned[match.end():end - 1]
        columns = [found.group(1) for line in body.splitlines()
                   if (found := re.match(r"\s*(\w+)\s+\S", line))]
        declarations[name] = columns
    require(bool(declarations), f"No CREATE TABLE declarations found in {source}")
    return {"path": relative_path, "sha256": hashlib.sha256(source.read_bytes()).hexdigest(),
            "table_count": len(declarations), "columns": declarations}


def source_traceability() -> dict:
    dv = source_inventory("datavault/ddl.sql")
    norm = source_inventory("normalized_model/ddl.sql")
    required = {
        "datavault.h_platform": ["platform_hk", "platform_code", "load_dt", "record_source"],
        "datavault.h_person": ["person_hk", "person_bk", "load_dt", "record_source"],
        "datavault.h_platform_account": ["account_hk", "platform_hk", "account_bk", "load_dt", "record_source"],
        "datavault.h_repository": ["repository_hk", "platform_hk", "repository_bk", "load_dt", "record_source"],
        "datavault.h_activity_event": ["activity_event_hk", "platform_hk", "source_event_bk", "load_dt", "record_source"],
        "datavault.s_platform_account_attributes": ["account_hk", "profile_url", "load_dt", "record_source"],
        "datavault.s_activity_event_attributes": ["activity_event_hk", "event_type", "event_ts", "load_dt", "record_source"],
        "datavault.l_activity_actor": ["activity_event_hk", "person_hk", "account_hk", "load_dt", "record_source"],
        "datavault.l_activity_repository": ["activity_event_hk", "repository_hk", "load_dt", "record_source"],
        "normalized_model.persons": ["person_id", "person_external_id"],
        "normalized_model.platform_accounts": ["account_id", "platform_code", "account_external_id", "profile_url"],
        "normalized_model.gitlab_repositories": ["repository_id"],
        "normalized_model.gitlab_commits": ["commit_id", "repository_id", "person_id", "account_id", "committed_at"],
        "normalized_model.zulip_messages": ["message_id", "event_name", "message_ts"],
    }
    actual = {**dv["columns"], **norm["columns"]}
    for table, columns in required.items():
        require(table in actual, f"Source table missing: {table}")
        require(set(columns).issubset(actual[table]), f"Source columns missing: {table}")
    return {
        "all_referenced_source_fields_found": True,
        "required_columns": required,
        "actual_sources": [dv, norm],
        "relationship_to_actual_ddl": {
            "dv": "A 9-table typed ClickHouse subset mapped to actual hub/link/satellite fields; logical identity/reference constraints are checked by explicit SELECT queries.",
            "normalized": "An 8-table versioned, provenance-preserving ClickHouse reference, not the original 10-table current-state-oriented schema. Source tables, a shared event envelope, relation tables and account_versions are explicit generalizations/extensions.",
            "new_definitions": "The language and reviewer tables are proposed fixture extensions; no claim that they already exist in either original DDL.",
            "omitted": "ReplacingMergeTree behavior of original satellites, DateTime64 physical layout, hashes/hashdiff, materialized columns, other domain objects, source payloads and original ETL.",
        },
    }


def check_one(model: str, scenario: str) -> tuple[dict, dict, dict]:
    db = make_fixture(model, scenario)
    try:
        definitions_before = table_definitions(db)
        records_before = table_rows(db, definitions_before)
        integrity_before = validate_logical_integrity(db, definitions_before)
        identity_before = business_identities(db, model)
        old_answer = canonical(db, model, OLD_CUTOFF)
        require(len(old_answer["events"]) == 2, "Fixture must contain two source-scoped events")
        require(len({tuple(row[:2]) for row in old_answer["events"]}) == 2,
                "Identical local event ids from two sources must remain distinct")
        require(canonical(db, model, NEW_CUTOFF) == old_answer,
                "Before extension no later observations are expected")
        migrate(db, model, scenario)
        definitions_after = table_definitions(db)
        records_after = table_rows(db, definitions_after)
        integrity_after = validate_logical_integrity(db, definitions_after)
        changed = sorted(name for name in definitions_before if name in definitions_after
                         and definitions_before[name] != definitions_after[name])
        removed = sorted(set(definitions_before) - set(definitions_after))
        added = sorted(set(definitions_after) - set(definitions_before))
        require(not changed and not removed, f"{model}/{scenario}: old definition changed or removed")
        require(added == sorted(SCENARIOS[scenario]["new_tables"][model]),
                f"{model}/{scenario}: unexpected new definitions")
        for name, old_rows in records_before.items():
            require(Counter(map(tuple, old_rows)) <= Counter(map(tuple, records_after[name])),
                    f"{model}/{scenario}: original stored row was lost in {name}")
        identity_after = business_identities(db, model)
        for name, old_rows in identity_before.items():
            require(set(map(tuple, old_rows)).issubset(map(tuple, identity_after[name])),
                    f"{model}/{scenario}: original identity changed in {name}")
        old_answer_after = canonical(db, model, OLD_CUTOFF)
        require(old_answer_after == old_answer, f"{model}/{scenario}: old-cutoff answer changed")
        new_answer = canonical(db, model, NEW_CUTOFF)
        check_expected_change(scenario, old_answer, new_answer)
        details = {
            "passed": True,
            "runtime": db.environment(include_tables=True),
            "database": db.database,
            "definitions": {
                "unit": "actual user-defined ClickHouse MergeTree table",
                "inventory": ["system.tables", "system.columns", "SHOW CREATE TABLE"],
                "before_count": len(definitions_before), "after_count": len(definitions_after),
                "existing_changed": changed, "existing_changed_count": len(changed),
                "removed": removed, "added": added, "added_count": len(added),
                "before_sha256": digest(definitions_before), "after_sha256": digest(definitions_after),
                "before": definitions_before, "after": definitions_after,
                "added_sql": {name: definitions_after[name]["show_create"] for name in added},
            },
            "checks": {
                "all_actual_engines_are_mergetree": True,
                "all_old_definitions_unchanged": True, "all_old_rows_preserved": True,
                "all_old_business_identities_preserved": True, "all_old_event_facts_preserved": True,
                "old_cutoff_answer_preserved": True, "new_facts_match_explicit_expected_change": True,
                "explicit_uniqueness_and_reference_queries_passed": True,
            },
            "logical_integrity": {"before": integrity_before, "after": integrity_after},
            "stored_rows": {"before": {name: len(value) for name, value in records_before.items()},
                            "after": {name: len(value) for name, value in records_after.items()}},
            "business_identities_before": identity_before,
            "business_identities_after": identity_after,
            "historical_query": {
                "cutoff": OLD_CUTOFF, "before_sha256": digest(old_answer),
                "after_sha256": digest(old_answer_after),
                "semantics": "Visible stored facts and profile versions by load time; no inferred valid-time history.",
            },
            "executed_ddl": list(db.ddl_statements),
        }
        return details, old_answer, new_answer
    finally:
        db.close()


def run() -> dict:
    trace = source_traceability()
    cases = []
    failures = []
    for scenario, specification in SCENARIOS.items():
        try:
            dv, old_dv, new_dv = check_one("dv", scenario)
            norm, old_norm, new_norm = check_one("normalized", scenario)
            require(old_dv == old_norm, f"{scenario}: initial canonical answers differ")
            require(new_dv == new_norm, f"{scenario}: final canonical answers differ")
            cases.append({"scenario": scenario, "description": specification["description"],
                          "passed": True, "models": {"dv": dv, "normalized": norm},
                          "paired_semantic_equivalence": True,
                          "canonical_before": old_dv, "canonical_after": new_dv})
        except Exception as error:
            failures.append({"scenario": scenario, "type": type(error).__name__, "message": str(error)})
            cases.append({"scenario": scenario, "description": specification["description"], "passed": False})
    return {
        "provenance": {
            "kind": "executed_structural_checks_on_minimal_clickhouse_schemas",
            "executed_at_utc": datetime.now(timezone.utc).isoformat(),
            "clickhouse_fixture_ddl_executed": any(case["passed"] for case in cases),
            "original_full_ddl_executed_by_this_program": False,
            "original_etl_executed": False, "original_data_used": False, "performance_measured": False,
            "script_sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
            "runtime_sha256": hashlib.sha256((Path(__file__).parent / "ch_runtime.py").read_bytes()).hexdigest(),
            "python": sys.version.split()[0],
        },
        "protocol": {
            "independent_scenarios": True, "scenario_count": len(SCENARIOS),
            "models": ["dv", "normalized"], "old_cutoff": OLD_CUTOFF, "new_cutoff": NEW_CUTOFF,
            "source_identity": "source instance plus local business id; fixture numeric surrogates are explicit",
            "baseline_history": "Both initial ClickHouse fixtures store observed profile versions and record_source. The normalized fixture is deliberately extended beyond the original current-state DDL.",
            "property_history_scenario": "Append a second observation of an existing property into version-capable tables. No past value or valid interval is reconstructed.",
            "actor_relation": "An explicitly stored observation in the fixture, not a derived historical resolver.",
            "storage": "All created fixture tables use MergeTree and are inventoried from the running ClickHouse engine.",
            "time_fields": "Int64 logical time coordinates in the controlled fixtures, not the DateTime64 physical layout of the complete source DDL.",
            "constraint_scope": "Logical uniqueness and references are checked explicitly by SELECT, not enforced by MergeTree declarations.",
            "not_tested": ["original production ETL", "hash-key generation", "late corrections of relationships",
                           "business-time intervals", "concurrent extension", "all original entities",
                           "arbitrary source schema changes", "developer effort", "query latency"],
        },
        "source_traceability": trace,
        "summary": {"scenarios": len(cases), "passed": sum(case["passed"] for case in cases),
                    "all_passed": not failures and len(cases) == len(SCENARIOS),
                    "counting_unit": "paired structural scenario, not individual checks or independent empirical samples"},
        "cases": cases, "failures": failures,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=ROOT / "results/evolution_checks.json")
    args = parser.parse_args()
    result = run()
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(json.dumps({"output": str(args.output), **result["summary"]}, ensure_ascii=False))
    if not result["summary"]["all_passed"]:
        print(json.dumps(result["failures"], ensure_ascii=False), file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
