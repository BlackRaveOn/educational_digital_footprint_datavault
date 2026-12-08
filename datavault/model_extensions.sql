-- Additive structures for the explicitly qualified model contract.
-- Run only after ddl.sql in a separately prepared deployment.
-- Executable ClickHouse DDL; the separate DDL verification records its engine and table inventory.
-- It does not migrate existing rows, infer missing valid-time history, or assign
-- assertion metadata to unqualified legacy L_ACTIVITY_ACTOR/PROJECT records.
-- Base: 8 Hubs, 10 Links, 15 Satellites. Added: 1 Link, 6 Satellites.
-- Resulting declared structure: 8 Hubs, 11 Links, 21 Satellites.

-- Observed account belongs to the source event. It does not depend on PERSON.
-- The loading contract enforces one immutable account for a source event,
-- namespace-compatible endpoints, and event/source identity uniqueness.
CREATE TABLE IF NOT EXISTS datavault.l_activity_account
(
    link_hk UInt64,
    activity_event_hk UInt64,
    account_hk UInt64,
    load_dt DateTime64(3, 'UTC'),
    record_source LowCardinality(String),
    source_ref String
)
ENGINE = MergeTree
ORDER BY (activity_event_hk, account_hk, link_hk, load_dt);

-- A Link identifies an immutable endpoint tuple. episode_id identifies an
-- independently correctable occurrence of that relationship. It must be stable
-- across corrections and must not be derived from a correctable validity bound.
-- None/NULL lower and upper bounds mean -infinity and +infinity respectively.
-- Latest visible version is selected per (link_hk, episode_id), BEFORE testing
-- retraction and valid_from <= event_ts < valid_to.
CREATE TABLE IF NOT EXISTS datavault.s_person_platform_account_episode
(
    link_hk UInt64,
    episode_id String,
    valid_from Nullable(DateTime64(3, 'UTC')),
    valid_to Nullable(DateTime64(3, 'UTC')),
    load_dt DateTime64(3, 'UTC'),
    is_retracted Bool,
    record_source LowCardinality(String),
    source_ref String,
    hashdiff String
)
ENGINE = MergeTree
ORDER BY (link_hk, episode_id, load_dt);

-- A project association has a specifically declared meaning: the educational
-- project associated with this service object. It does not follow from a
-- person's membership in projects, and need not equal a separately declared
-- project on an event when that declaration has a different meaning.
CREATE TABLE IF NOT EXISTS datavault.s_project_repository_episode
(
    link_hk UInt64,
    episode_id String,
    valid_from Nullable(DateTime64(3, 'UTC')),
    valid_to Nullable(DateTime64(3, 'UTC')),
    load_dt DateTime64(3, 'UTC'),
    is_retracted Bool,
    record_source LowCardinality(String),
    source_ref String,
    hashdiff String
)
ENGINE = MergeTree
ORDER BY (link_hk, episode_id, load_dt);

CREATE TABLE IF NOT EXISTS datavault.s_project_stream_topic_episode
(
    link_hk UInt64,
    episode_id String,
    valid_from Nullable(DateTime64(3, 'UTC')),
    valid_to Nullable(DateTime64(3, 'UTC')),
    load_dt DateTime64(3, 'UTC'),
    is_retracted Bool,
    record_source LowCardinality(String),
    source_ref String,
    hashdiff String
)
ENGINE = MergeTree
ORDER BY (link_hk, episode_id, load_dt);

CREATE TABLE IF NOT EXISTS datavault.s_project_task_card_episode
(
    link_hk UInt64,
    episode_id String,
    valid_from Nullable(DateTime64(3, 'UTC')),
    valid_to Nullable(DateTime64(3, 'UTC')),
    load_dt DateTime64(3, 'UTC'),
    is_retracted Bool,
    record_source LowCardinality(String),
    source_ref String,
    hashdiff String
)
ENGINE = MergeTree
ORDER BY (link_hk, episode_id, load_dt);

-- A direct activity relation records an assertion. It is not silently replaced
-- with the context obtained at an arbitrary later cutoff. Several assertions
-- may support the same endpoint tuple and have distinct assertion_id values.
-- claim_kind is source | derived | legacy; relation_meaning for actor is actor.
-- A derived assertion uses account_history_v1 and an explicit knowledge_cutoff.
-- Source and legacy assertions have NULL knowledge_cutoff and rule_version.
CREATE TABLE IF NOT EXISTS datavault.s_activity_actor_assertion
(
    link_hk UInt64,
    assertion_id String,
    claim_kind LowCardinality(String),
    relation_meaning LowCardinality(String),
    knowledge_cutoff Nullable(DateTime64(3, 'UTC')),
    rule_version Nullable(String),
    load_dt DateTime64(3, 'UTC'),
    is_retracted Bool,
    record_source LowCardinality(String),
    source_ref String,
    hashdiff String
)
ENGINE = MergeTree
ORDER BY (link_hk, assertion_id, load_dt);

-- Project meanings are declared_project | object_project. They are separate
-- output channels. Only object_project has the implemented derivation rule
-- object_history_v1. No project-membership shortcut or implicit priority is used.
CREATE TABLE IF NOT EXISTS datavault.s_activity_project_assertion
(
    link_hk UInt64,
    assertion_id String,
    claim_kind LowCardinality(String),
    relation_meaning LowCardinality(String),
    knowledge_cutoff Nullable(DateTime64(3, 'UTC')),
    rule_version Nullable(String),
    load_dt DateTime64(3, 'UTC'),
    is_retracted Bool,
    record_source LowCardinality(String),
    source_ref String,
    hashdiff String
)
ENGINE = MergeTree
ORDER BY (link_hk, assertion_id, load_dt);

-- MergeTree does not enforce the logical uniqueness, FK, or version rules.
-- The loader must validate endpoints, stable identities, event immutability,
-- exact duplicate delivery, valid bounds, and conflicting equal-time versions.
-- Conflicting rows must not be hidden by arbitrary version tie-breaking.
-- hashdiff is supporting metadata, not a replacement for semantic identity or
-- a proof of collision freedom. The semantic checks compare exact values in dedicated ClickHouse tables.
-- Existing single-interval effectivity rows can be mapped only when their
-- episode identity and meaning are known. Unknown earlier history remains
-- unknown; no migration is supplied here.
