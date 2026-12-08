-- Нормализованная схема для парного сравнения запросов.
-- ClickHouse DDL.

CREATE DATABASE IF NOT EXISTS normalized_model;

-- ============================================================
-- Общие таблицы
-- ============================================================

CREATE TABLE IF NOT EXISTS normalized_model.persons
(
    person_id UInt64,
    person_external_id String,
    full_name_hash String,
    email_hash String,
    edu_group LowCardinality(String),
    is_student Bool,
    created_at DateTime DEFAULT now(),
    updated_at DateTime DEFAULT now()
)
ENGINE = ReplacingMergeTree(updated_at)
ORDER BY person_id;

CREATE TABLE IF NOT EXISTS normalized_model.projects
(
    project_id UInt64,
    cabinet_project_id Nullable(UInt64),
    project_name String,
    study_year LowCardinality(String),
    date_start Nullable(DateTime),
    date_finish Nullable(DateTime),
    project_type LowCardinality(String),
    department LowCardinality(String),
    created_at DateTime DEFAULT now(),
    updated_at DateTime DEFAULT now()
)
ENGINE = ReplacingMergeTree(updated_at)
ORDER BY project_id;

CREATE TABLE IF NOT EXISTS normalized_model.platform_accounts
(
    account_id UInt64,
    person_id Nullable(UInt64),
    platform_code LowCardinality(String),
    account_external_id String,
    username_hash String,
    display_name_hash String,
    profile_url String,
    account_created_at Nullable(DateTime),
    last_activity_at Nullable(DateTime),
    created_at DateTime DEFAULT now(),
    updated_at DateTime DEFAULT now()
)
ENGINE = ReplacingMergeTree(updated_at)
ORDER BY (platform_code, account_id);

CREATE TABLE IF NOT EXISTS normalized_model.project_memberships
(
    project_membership_id UInt64,
    project_id UInt64,
    person_id UInt64,
    vacancy String,
    vacancy_id Nullable(UInt64),
    project_role LowCardinality(String),
    project_status LowCardinality(String),
    skills Array(String),
    changed_at Nullable(DateTime),
    work_started_at Nullable(DateTime),
    work_ended_at Nullable(DateTime),
    leader_confirm Nullable(Bool),
    student_confirm Nullable(Bool),
    leader_comment String,
    created_at DateTime DEFAULT now(),
    updated_at DateTime DEFAULT now()
)
ENGINE = ReplacingMergeTree(updated_at)
ORDER BY (person_id, project_id, project_role, changed_at, project_membership_id)
SETTINGS allow_nullable_key = 1;

-- ============================================================
-- GitLab
-- ============================================================

CREATE TABLE IF NOT EXISTS normalized_model.gitlab_repositories
(
    repository_id UInt64,
    project_id UInt64,
    repository_name String,
    repository_url String,
    languages Array(String),
    repository_created_at Nullable(DateTime),
    created_at DateTime DEFAULT now(),
    updated_at DateTime DEFAULT now()
)
ENGINE = ReplacingMergeTree(updated_at)
ORDER BY (project_id, repository_id);

CREATE TABLE IF NOT EXISTS normalized_model.gitlab_commits
(
    commit_id UInt64,
    repository_id UInt64,
    project_id UInt64,
    person_id Nullable(UInt64),
    account_id Nullable(UInt64),
    commit_sha String,
    author_name_hash String,
    author_email_hash String,
    commit_message String,
    additions UInt32,
    deletions UInt32,
    total_changes UInt32,
    committed_at DateTime,
    created_at DateTime DEFAULT now()
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(committed_at)
ORDER BY (project_id, repository_id, committed_at, commit_id);

-- ============================================================
-- Zulip
-- ============================================================

CREATE TABLE IF NOT EXISTS normalized_model.zulip_stream_topics
(
    stream_topic_id UInt64,
    project_id Nullable(UInt64),
    stream_name String,
    topic_name String,
    created_at DateTime DEFAULT now(),
    updated_at DateTime DEFAULT now()
)
ENGINE = ReplacingMergeTree(updated_at)
ORDER BY (stream_name, topic_name, stream_topic_id);

CREATE TABLE IF NOT EXISTS normalized_model.zulip_messages
(
    message_id UInt64,
    stream_topic_id UInt64,
    person_id Nullable(UInt64),
    account_id Nullable(UInt64),
    event_name LowCardinality(String),
    message_content String,
    message_ts DateTime,
    created_at DateTime DEFAULT now()
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(message_ts)
ORDER BY (message_ts, stream_topic_id, person_id, message_id)
SETTINGS allow_nullable_key = 1;

-- ============================================================
-- Wekan
-- ============================================================

CREATE TABLE IF NOT EXISTS normalized_model.wekan_cards
(
    task_card_id UInt64,
    project_id UInt64,
    card_external_id String,
    board_title String,
    card_title String,
    card_description String,
    card_created_at Nullable(DateTime),
    created_at DateTime DEFAULT now(),
    updated_at DateTime DEFAULT now()
)
ENGINE = ReplacingMergeTree(updated_at)
ORDER BY (project_id, task_card_id);

CREATE TABLE IF NOT EXISTS normalized_model.wekan_card_events
(
    card_event_id UInt64,
    task_card_id UInt64,
    project_id UInt64,
    creator_person_id Nullable(UInt64),
    creator_account_id Nullable(UInt64),
    assignee_person_id Nullable(UInt64),
    assignee_account_id Nullable(UInt64),
    event_name LowCardinality(String),
    card_status LowCardinality(String),
    hours UInt16,
    is_completed Bool,
    card_updated_at Nullable(DateTime),
    card_completed_at Nullable(DateTime),
    event_ts DateTime,
    created_at DateTime DEFAULT now()
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(event_ts)
ORDER BY (project_id, task_card_id, event_ts, card_event_id);
