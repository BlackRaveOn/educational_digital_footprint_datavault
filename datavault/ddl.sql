-- Исторический слой Data Vault 2.0.
-- ClickHouse DDL: Hubs, Links и Satellites.

CREATE DATABASE IF NOT EXISTS datavault;

-- ============================================================
-- Hubs
-- ============================================================

CREATE TABLE IF NOT EXISTS datavault.h_person
(
    person_hk UInt64,
    person_bk String,
    load_dt DateTime64(3) DEFAULT now64(3),
    record_source LowCardinality(String)
)
ENGINE = MergeTree
ORDER BY person_hk;

CREATE TABLE IF NOT EXISTS datavault.h_project
(
    project_hk UInt64,
    project_bk String,
    load_dt DateTime64(3) DEFAULT now64(3),
    record_source LowCardinality(String)
)
ENGINE = MergeTree
ORDER BY project_hk;

CREATE TABLE IF NOT EXISTS datavault.h_platform
(
    platform_hk UInt64,
    platform_code LowCardinality(String),
    load_dt DateTime64(3) DEFAULT now64(3),
    record_source LowCardinality(String)
)
ENGINE = MergeTree
ORDER BY platform_hk;

-- Идентификатор объекта платформы рассматривается вместе с platform_hk:
-- одинаковые локальные id в разных источниках не должны давать один ключ.

CREATE TABLE IF NOT EXISTS datavault.h_platform_account
(
    account_hk UInt64,
    platform_hk UInt64,
    account_bk String,
    load_dt DateTime64(3) DEFAULT now64(3),
    record_source LowCardinality(String)
)
ENGINE = MergeTree
ORDER BY (platform_hk, account_hk);

CREATE TABLE IF NOT EXISTS datavault.h_repository
(
    repository_hk UInt64,
    repository_bk String,
    platform_hk UInt64,
    load_dt DateTime64(3) DEFAULT now64(3),
    record_source LowCardinality(String)
)
ENGINE = MergeTree
ORDER BY (platform_hk, repository_hk);

CREATE TABLE IF NOT EXISTS datavault.h_stream_topic
(
    stream_topic_hk UInt64,
    platform_hk UInt64,
    stream_topic_bk String,
    load_dt DateTime64(3) DEFAULT now64(3),
    record_source LowCardinality(String)
)
ENGINE = MergeTree
ORDER BY (platform_hk, stream_topic_hk);

CREATE TABLE IF NOT EXISTS datavault.h_task_card
(
    task_card_hk UInt64,
    platform_hk UInt64,
    card_bk String,
    load_dt DateTime64(3) DEFAULT now64(3),
    record_source LowCardinality(String)
)
ENGINE = MergeTree
ORDER BY (platform_hk, task_card_hk);

CREATE TABLE IF NOT EXISTS datavault.h_activity_event
(
    activity_event_hk UInt64,
    source_event_bk String,
    platform_hk UInt64,
    load_dt DateTime64(3) DEFAULT now64(3),
    record_source LowCardinality(String)
)
ENGINE = MergeTree
ORDER BY (platform_hk, activity_event_hk);

-- ============================================================
-- Links
-- ============================================================

CREATE TABLE IF NOT EXISTS datavault.l_person_platform_account
(
    link_hk UInt64,
    person_hk UInt64,
    account_hk UInt64,
    load_dt DateTime64(3) DEFAULT now64(3),
    record_source LowCardinality(String)
)
ENGINE = MergeTree
ORDER BY (person_hk, account_hk, link_hk);

CREATE TABLE IF NOT EXISTS datavault.l_person_project
(
    link_hk UInt64,
    person_hk UInt64,
    project_hk UInt64,
    load_dt DateTime64(3) DEFAULT now64(3),
    record_source LowCardinality(String)
)
ENGINE = MergeTree
ORDER BY (person_hk, project_hk, link_hk);

CREATE TABLE IF NOT EXISTS datavault.l_project_repository
(
    link_hk UInt64,
    project_hk UInt64,
    repository_hk UInt64,
    load_dt DateTime64(3) DEFAULT now64(3),
    record_source LowCardinality(String)
)
ENGINE = MergeTree
ORDER BY (project_hk, repository_hk, link_hk);

CREATE TABLE IF NOT EXISTS datavault.l_project_stream_topic
(
    link_hk UInt64,
    project_hk UInt64,
    stream_topic_hk UInt64,
    load_dt DateTime64(3) DEFAULT now64(3),
    record_source LowCardinality(String)
)
ENGINE = MergeTree
ORDER BY (project_hk, stream_topic_hk, link_hk);

CREATE TABLE IF NOT EXISTS datavault.l_project_task_card
(
    link_hk UInt64,
    project_hk UInt64,
    task_card_hk UInt64,
    load_dt DateTime64(3) DEFAULT now64(3),
    record_source LowCardinality(String)
)
ENGINE = MergeTree
ORDER BY (project_hk, task_card_hk, link_hk);

CREATE TABLE IF NOT EXISTS datavault.l_activity_actor
(
    link_hk UInt64,
    activity_event_hk UInt64,
    person_hk UInt64,
    account_hk UInt64,
    load_dt DateTime64(3) DEFAULT now64(3),
    record_source LowCardinality(String)
)
ENGINE = MergeTree
PARTITION BY intDiv(activity_event_hk, 1000000000)
ORDER BY (activity_event_hk, person_hk, account_hk, link_hk);

CREATE TABLE IF NOT EXISTS datavault.l_activity_project
(
    link_hk UInt64,
    activity_event_hk UInt64,
    project_hk UInt64,
    load_dt DateTime64(3) DEFAULT now64(3),
    record_source LowCardinality(String)
)
ENGINE = MergeTree
PARTITION BY intDiv(activity_event_hk, 1000000000)
ORDER BY (project_hk, activity_event_hk, link_hk);

CREATE TABLE IF NOT EXISTS datavault.l_activity_repository
(
    link_hk UInt64,
    activity_event_hk UInt64,
    repository_hk UInt64,
    load_dt DateTime64(3) DEFAULT now64(3),
    record_source LowCardinality(String)
)
ENGINE = MergeTree
PARTITION BY intDiv(activity_event_hk, 1000000000)
ORDER BY (repository_hk, activity_event_hk, link_hk);

CREATE TABLE IF NOT EXISTS datavault.l_activity_stream_topic
(
    link_hk UInt64,
    activity_event_hk UInt64,
    stream_topic_hk UInt64,
    load_dt DateTime64(3) DEFAULT now64(3),
    record_source LowCardinality(String)
)
ENGINE = MergeTree
PARTITION BY intDiv(activity_event_hk, 1000000000)
ORDER BY (stream_topic_hk, activity_event_hk, link_hk);

CREATE TABLE IF NOT EXISTS datavault.l_activity_task_card
(
    link_hk UInt64,
    activity_event_hk UInt64,
    task_card_hk UInt64,
    load_dt DateTime64(3) DEFAULT now64(3),
    record_source LowCardinality(String)
)
ENGINE = MergeTree
PARTITION BY intDiv(activity_event_hk, 1000000000)
ORDER BY (task_card_hk, activity_event_hk, link_hk);

-- ============================================================
-- Satellites
-- ============================================================

CREATE TABLE IF NOT EXISTS datavault.s_platform_attributes
(
    platform_hk UInt64,
    platform_name String,
    load_dt DateTime64(3) DEFAULT now64(3),
    record_source LowCardinality(String),
    hashdiff String
)
ENGINE = ReplacingMergeTree(load_dt)
ORDER BY (platform_hk, load_dt);

CREATE TABLE IF NOT EXISTS datavault.s_person_platform_account_effectivity
(
    link_hk UInt64,
    valid_from Nullable(DateTime),
    valid_to Nullable(DateTime),
    load_dt DateTime64(3) DEFAULT now64(3),
    record_source LowCardinality(String),
    hashdiff String
)
ENGINE = ReplacingMergeTree(load_dt)
ORDER BY (link_hk, load_dt);

CREATE TABLE IF NOT EXISTS datavault.s_person_project_membership
(
    link_hk UInt64,
    project_role LowCardinality(String),
    project_status LowCardinality(String),
    changed_at Nullable(DateTime),
    work_started_at Nullable(DateTime),
    work_ended_at Nullable(DateTime),
    load_dt DateTime64(3) DEFAULT now64(3),
    record_source LowCardinality(String),
    hashdiff String
)
ENGINE = ReplacingMergeTree(load_dt)
ORDER BY (link_hk, load_dt);

CREATE TABLE IF NOT EXISTS datavault.s_activity_event_attributes
(
    activity_event_hk UInt64,
    event_type LowCardinality(String),
    event_ts DateTime,
    event_date Date MATERIALIZED toDate(event_ts),
    load_dt DateTime64(3) DEFAULT now64(3),
    record_source LowCardinality(String),
    hashdiff String
)
ENGINE = ReplacingMergeTree(load_dt)
PARTITION BY toYYYYMM(event_date)
ORDER BY (activity_event_hk, event_ts, load_dt);

CREATE TABLE IF NOT EXISTS datavault.s_person_profile
(
    person_hk UInt64,
    full_name_hash String,
    first_name_hash String,
    last_name_hash String,
    middle_name_hash String,
    edu_group LowCardinality(String),
    is_student Bool,
    load_dt DateTime64(3) DEFAULT now64(3),
    record_source LowCardinality(String),
    hashdiff String
)
ENGINE = ReplacingMergeTree(load_dt)
ORDER BY (person_hk, load_dt);

CREATE TABLE IF NOT EXISTS datavault.s_person_email_hash
(
    person_hk UInt64,
    email_hash String,
    load_dt DateTime64(3) DEFAULT now64(3),
    record_source LowCardinality(String),
    hashdiff String
)
ENGINE = ReplacingMergeTree(load_dt)
ORDER BY (person_hk, load_dt);

CREATE TABLE IF NOT EXISTS datavault.s_project_attributes
(
    project_hk UInt64,
    project_name String,
    study_year LowCardinality(String),
    date_start Nullable(DateTime),
    date_finish Nullable(DateTime),
    project_type LowCardinality(String),
    department LowCardinality(String),
    load_dt DateTime64(3) DEFAULT now64(3),
    record_source LowCardinality(String),
    hashdiff String
)
ENGINE = ReplacingMergeTree(load_dt)
ORDER BY (project_hk, load_dt);

CREATE TABLE IF NOT EXISTS datavault.s_platform_account_attributes
(
    account_hk UInt64,
    username_hash String,
    display_name_hash String,
    profile_url String,
    account_created_at Nullable(DateTime),
    last_activity_at Nullable(DateTime),
    load_dt DateTime64(3) DEFAULT now64(3),
    record_source LowCardinality(String),
    hashdiff String
)
ENGINE = ReplacingMergeTree(load_dt)
ORDER BY (account_hk, load_dt);

CREATE TABLE IF NOT EXISTS datavault.s_repository_attributes
(
    repository_hk UInt64,
    repository_name String,
    repository_url String,
    languages Array(String),
    repository_created_at Nullable(DateTime),
    load_dt DateTime64(3) DEFAULT now64(3),
    record_source LowCardinality(String),
    hashdiff String
)
ENGINE = ReplacingMergeTree(load_dt)
ORDER BY (repository_hk, load_dt);

CREATE TABLE IF NOT EXISTS datavault.s_stream_topic_attributes
(
    stream_topic_hk UInt64,
    stream_name String,
    topic_name String,
    load_dt DateTime64(3) DEFAULT now64(3),
    record_source LowCardinality(String),
    hashdiff String
)
ENGINE = ReplacingMergeTree(load_dt)
ORDER BY (stream_topic_hk, load_dt);

CREATE TABLE IF NOT EXISTS datavault.s_task_card_attributes
(
    task_card_hk UInt64,
    card_title String,
    card_description String,
    board_title String,
    card_created_at Nullable(DateTime),
    load_dt DateTime64(3) DEFAULT now64(3),
    record_source LowCardinality(String),
    hashdiff String
)
ENGINE = ReplacingMergeTree(load_dt)
ORDER BY (task_card_hk, load_dt);

CREATE TABLE IF NOT EXISTS datavault.s_gitlab_commit_details
(
    activity_event_hk UInt64,
    commit_id UInt64,
    commit_sha String,
    author_name_hash String,
    author_email_hash String,
    commit_message String,
    additions UInt32,
    deletions UInt32,
    total_changes UInt32,
    committed_at DateTime,
    load_dt DateTime64(3) DEFAULT now64(3),
    record_source LowCardinality(String),
    hashdiff String
)
ENGINE = ReplacingMergeTree(load_dt)
PARTITION BY toYYYYMM(committed_at)
ORDER BY (activity_event_hk, committed_at, load_dt);

CREATE TABLE IF NOT EXISTS datavault.s_zulip_message_details
(
    activity_event_hk UInt64,
    message_id UInt64,
    message_content String,
    event_name LowCardinality(String),
    stream_name String,
    topic_name String,
    message_ts DateTime,
    load_dt DateTime64(3) DEFAULT now64(3),
    record_source LowCardinality(String),
    hashdiff String
)
ENGINE = ReplacingMergeTree(load_dt)
PARTITION BY toYYYYMM(message_ts)
ORDER BY (activity_event_hk, message_ts, load_dt);

CREATE TABLE IF NOT EXISTS datavault.s_wekan_card_event_details
(
    activity_event_hk UInt64,
    card_id String,
    event_name LowCardinality(String),
    creator_account_hk UInt64,
    assignee_account_hk UInt64,
    card_status LowCardinality(String),
    hours UInt16,
    is_completed Bool,
    card_updated_at Nullable(DateTime),
    card_completed_at Nullable(DateTime),
    card_created_at Nullable(DateTime),
    load_dt DateTime64(3) DEFAULT now64(3),
    record_source LowCardinality(String),
    hashdiff String
)
ENGINE = ReplacingMergeTree(load_dt)
PARTITION BY toYYYYMM(coalesce(card_updated_at, card_created_at, toDateTime('1970-01-01 00:00:00')))
ORDER BY (activity_event_hk, load_dt);

CREATE TABLE IF NOT EXISTS datavault.s_activity_event_metrics
(
    activity_event_hk UInt64,
    metrics Map(LowCardinality(String), Float64),
    load_dt DateTime64(3) DEFAULT now64(3),
    record_source LowCardinality(String),
    hashdiff String
)
ENGINE = ReplacingMergeTree(load_dt)
ORDER BY (activity_event_hk, load_dt);
