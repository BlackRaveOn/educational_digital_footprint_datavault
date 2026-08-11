-- Аналитические витрины для GitLab, Zulip и Wekan.
-- ClickHouse DDL.

CREATE DATABASE IF NOT EXISTS datamart;

-- ============================================================
-- GitLab
-- ============================================================

CREATE TABLE IF NOT EXISTS datamart.gitlab_daily_summary
(
    date Date,
    person_hk UInt64,
    project_hk UInt64,
    repository_hk UInt64,
    commits_count UInt64,
    additions UInt64,
    deletions UInt64,
    total_changes UInt64,
    first_commit_at DateTime,
    last_commit_at DateTime,
    created_at DateTime DEFAULT now()
)
ENGINE = ReplacingMergeTree(created_at)
PARTITION BY toYYYYMM(date)
ORDER BY (date, person_hk, project_hk, repository_hk);

CREATE TABLE IF NOT EXISTS datamart.gitlab_user_summary
(
    person_hk UInt64,
    commits_count UInt64,
    repositories_count UInt32,
    projects_count UInt32,
    additions UInt64,
    deletions UInt64,
    total_changes UInt64,
    first_commit_at DateTime,
    last_commit_at DateTime,
    active_days UInt32,
    created_at DateTime DEFAULT now()
)
ENGINE = ReplacingMergeTree(created_at)
ORDER BY person_hk;

CREATE TABLE IF NOT EXISTS datamart.gitlab_repository_summary
(
    repository_hk UInt64,
    project_hk UInt64,
    repository_name String,
    commits_count UInt64,
    unique_authors UInt64,
    additions UInt64,
    deletions UInt64,
    total_changes UInt64,
    first_commit_at DateTime,
    last_commit_at DateTime,
    created_at DateTime DEFAULT now()
)
ENGINE = ReplacingMergeTree(created_at)
ORDER BY (project_hk, repository_hk);

-- ============================================================
-- Zulip
-- ============================================================

CREATE TABLE IF NOT EXISTS datamart.zulip_daily_summary
(
    date Date,
    person_hk UInt64,
    stream_topic_hk UInt64,
    message_created_count UInt64,
    reaction_added_count UInt64,
    user_mentioned_count UInt64,
    message_updated_count UInt64,
    reaction_removed_count UInt64,
    total_activity UInt64,
    created_at DateTime DEFAULT now()
)
ENGINE = ReplacingMergeTree(created_at)
PARTITION BY toYYYYMM(date)
ORDER BY (date, person_hk, stream_topic_hk);

CREATE TABLE IF NOT EXISTS datamart.zulip_user_summary
(
    person_hk UInt64,
    total_activity UInt64,
    messages_created UInt64,
    reactions_added UInt64,
    mentions UInt64,
    messages_updated UInt64,
    reactions_removed UInt64,
    first_activity_time DateTime,
    last_activity_time DateTime,
    max_activity_in_single_day UInt64,
    avg_activity_per_day Float64,
    person_streams Array(String),
    favorite_stream String,
    person_topics Array(String),
    favorite_topic String,
    created_at DateTime DEFAULT now()
)
ENGINE = ReplacingMergeTree(created_at)
ORDER BY person_hk;

CREATE TABLE IF NOT EXISTS datamart.zulip_stream_topic_summary
(
    stream_topic_hk UInt64,
    stream_name String,
    topic_name String,
    first_person_hk UInt64,
    first_message_time DateTime,
    last_person_hk UInt64,
    last_message_time DateTime,
    message_count UInt64,
    unique_person_count UInt64,
    created_at DateTime DEFAULT now()
)
ENGINE = ReplacingMergeTree(created_at)
ORDER BY (stream_name, topic_name, stream_topic_hk);

-- ============================================================
-- Wekan
-- ============================================================

CREATE TABLE IF NOT EXISTS datamart.wekan_daily_summary
(
    date Date,
    assignee_hk UInt64,
    project_hk UInt64,
    task_card_hk UInt64,
    created_count UInt64,
    completed_count UInt64,
    status_change_count UInt64,
    hours_credited UInt64,
    created_at DateTime DEFAULT now()
)
ENGINE = ReplacingMergeTree(created_at)
PARTITION BY toYYYYMM(date)
ORDER BY (date, assignee_hk, project_hk, task_card_hk);

CREATE TABLE IF NOT EXISTS datamart.wekan_user_summary
(
    assignee_hk UInt64,
    projects_list Array(UInt64),
    unique_projects_count UInt32,
    total_hours UInt64,
    average_hours Float64,
    median_hours Float64,
    max_hours UInt16,
    min_hours UInt16,
    cards_assigned UInt64,
    cards_created UInt64,
    cards_completed UInt64,
    hours_last_month UInt64,
    hours_last_year UInt64,
    first_activity DateTime,
    last_activity DateTime,
    created_at DateTime DEFAULT now()
)
ENGINE = ReplacingMergeTree(created_at)
ORDER BY assignee_hk;

CREATE TABLE IF NOT EXISTS datamart.wekan_project_summary
(
    project_hk UInt64,
    unique_cards UInt64,
    completed_cards UInt64,
    total_hours UInt64,
    avg_completion_days Float64,
    cards_without_description UInt64,
    max_hours_per_card UInt16,
    min_hours_per_card UInt16,
    average_hours_per_card Float64,
    unique_users UInt64,
    users_list Array(UInt64),
    created_at DateTime DEFAULT now()
)
ENGINE = ReplacingMergeTree(created_at)
ORDER BY project_hk;

CREATE TABLE IF NOT EXISTS datamart.wekan_card_status_summary
(
    assignee_hk UInt64,
    project_hk UInt64,
    task_card_hk UInt64,
    card_status LowCardinality(String),
    last_status_at DateTime,
    created_at DateTime DEFAULT now()
)
ENGINE = ReplacingMergeTree(created_at)
ORDER BY (project_hk, assignee_hk, task_card_hk, card_status);
