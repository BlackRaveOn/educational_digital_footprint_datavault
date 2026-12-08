-- Запросы Q01-Q09 по нормализованной схеме.
-- Параметры ClickHouse:
-- {person_id:UInt64}, {project_id:UInt64}, {start_date:Date}, {end_date:Date},
-- {cohort:String}, {top_n:UInt32}
-- Парная версия: data_vault_based_queries.sql.

-- ============================================================
-- Q01. Временная шкала активности студента, окно 30 дней
-- ============================================================

WITH
    {person_id:UInt64} AS p_person_id,
    {start_date:Date} AS p_start_date,
    {end_date:Date} AS p_end_date
SELECT
    activity_date,
    platform,
    sum(activity_count) AS activity_count,
    sum(commits_count) AS commits_count,
    sum(messages_count) AS messages_count,
    sum(cards_created) AS cards_created,
    sum(cards_completed) AS cards_completed,
    sum(hours_credited) AS hours_credited
FROM
(
    SELECT
        toDate(committed_at) AS activity_date,
        'gitlab' AS platform,
        count() AS activity_count,
        count() AS commits_count,
        toUInt64(0) AS messages_count,
        toUInt64(0) AS cards_created,
        toUInt64(0) AS cards_completed,
        toUInt64(0) AS hours_credited
    FROM normalized_model.gitlab_commits
    WHERE person_id = p_person_id
      AND toDate(committed_at) BETWEEN p_start_date AND p_end_date
    GROUP BY activity_date

    UNION ALL

    SELECT
        toDate(message_ts) AS activity_date,
        'zulip' AS platform,
        count() AS activity_count,
        toUInt64(0) AS commits_count,
        countIf(event_name = 'message_created') AS messages_count,
        toUInt64(0) AS cards_created,
        toUInt64(0) AS cards_completed,
        toUInt64(0) AS hours_credited
    FROM normalized_model.zulip_messages
    WHERE person_id = p_person_id
      AND toDate(message_ts) BETWEEN p_start_date AND p_end_date
    GROUP BY activity_date

    UNION ALL

    SELECT
        toDate(event_ts) AS activity_date,
        'wekan' AS platform,
        count() AS activity_count,
        toUInt64(0) AS commits_count,
        toUInt64(0) AS messages_count,
        countIf(event_name = 'card_created') AS cards_created,
        countIf(is_completed = 1) AS cards_completed,
        sum(toUInt64(hours)) AS hours_credited
    FROM normalized_model.wekan_card_events
    WHERE assignee_person_id = p_person_id
      AND toDate(event_ts) BETWEEN p_start_date AND p_end_date
    GROUP BY activity_date
)
GROUP BY activity_date, platform
ORDER BY activity_date, platform;


-- ============================================================
-- Q02. Недельная агрегация активности
-- ============================================================

WITH
    {start_date:Date} AS p_start_date,
    {end_date:Date} AS p_end_date
SELECT
    week_start,
    platform,
    sum(activity_count) AS activity_count,
    uniqExact(person_id) AS active_persons
FROM
(
    SELECT
        toStartOfWeek(toDate(committed_at), 1) AS week_start,
        'gitlab' AS platform,
        assumeNotNull(person_id) AS person_id,
        count() AS activity_count
    FROM normalized_model.gitlab_commits
    WHERE toDate(committed_at) BETWEEN p_start_date AND p_end_date
    GROUP BY week_start, person_id

    UNION ALL

    SELECT
        toStartOfWeek(toDate(message_ts), 1) AS week_start,
        'zulip' AS platform,
        assumeNotNull(person_id) AS person_id,
        count() AS activity_count
    FROM normalized_model.zulip_messages
    WHERE toDate(message_ts) BETWEEN p_start_date AND p_end_date
    GROUP BY week_start, person_id

    UNION ALL

    SELECT
        toStartOfWeek(toDate(event_ts), 1) AS week_start,
        'wekan' AS platform,
        assumeNotNull(assignee_person_id) AS person_id,
        count() AS activity_count
    FROM normalized_model.wekan_card_events
    WHERE toDate(event_ts) BETWEEN p_start_date AND p_end_date
    GROUP BY week_start, person_id
)
GROUP BY week_start, platform
ORDER BY week_start, platform;


-- ============================================================
-- Q03. Анализ месячной динамики
-- ============================================================

WITH
    {start_date:Date} AS p_start_date,
    {end_date:Date} AS p_end_date
SELECT
    month_start,
    platform,
    sum(activity_count) AS activity_count,
    uniqExact(person_id) AS active_persons,
    uniqExact(project_id) AS active_projects
FROM
(
    SELECT
        toStartOfMonth(toDate(committed_at)) AS month_start,
        'gitlab' AS platform,
        assumeNotNull(person_id) AS person_id,
        project_id,
        count() AS activity_count
    FROM normalized_model.gitlab_commits
    WHERE toDate(committed_at) BETWEEN p_start_date AND p_end_date
    GROUP BY month_start, person_id, project_id

    UNION ALL

    SELECT
        toStartOfMonth(toDate(m.message_ts)) AS month_start,
        'zulip' AS platform,
        assumeNotNull(m.person_id) AS person_id,
        assumeNotNull(t.project_id) AS project_id,
        count() AS activity_count
    FROM normalized_model.zulip_messages AS m
    LEFT JOIN normalized_model.zulip_stream_topics AS t
        ON m.stream_topic_id = t.stream_topic_id
    WHERE toDate(m.message_ts) BETWEEN p_start_date AND p_end_date
    GROUP BY month_start, person_id, project_id

    UNION ALL

    SELECT
        toStartOfMonth(toDate(event_ts)) AS month_start,
        'wekan' AS platform,
        assumeNotNull(assignee_person_id) AS person_id,
        project_id,
        count() AS activity_count
    FROM normalized_model.wekan_card_events
    WHERE toDate(event_ts) BETWEEN p_start_date AND p_end_date
    GROUP BY month_start, person_id, project_id
)
GROUP BY month_start, platform
ORDER BY month_start, platform;


-- ============================================================
-- Q04. Сводка использования платформ
-- ============================================================

WITH
    {start_date:Date} AS p_start_date,
    {end_date:Date} AS p_end_date
SELECT
    platform,
    sum(activity_count) AS activity_count,
    uniqExact(person_id) AS active_persons
FROM
(
    SELECT
        'gitlab' AS platform,
        assumeNotNull(person_id) AS person_id,
        count() AS activity_count
    FROM normalized_model.gitlab_commits
    WHERE toDate(committed_at) BETWEEN p_start_date AND p_end_date
    GROUP BY person_id

    UNION ALL

    SELECT
        'zulip' AS platform,
        assumeNotNull(person_id) AS person_id,
        count() AS activity_count
    FROM normalized_model.zulip_messages
    WHERE toDate(message_ts) BETWEEN p_start_date AND p_end_date
    GROUP BY person_id

    UNION ALL

    SELECT
        'wekan' AS platform,
        assumeNotNull(assignee_person_id) AS person_id,
        count() AS activity_count
    FROM normalized_model.wekan_card_events
    WHERE toDate(event_ts) BETWEEN p_start_date AND p_end_date
    GROUP BY person_id
)
GROUP BY platform
ORDER BY platform;


-- ============================================================
-- Q05. Показатели вовлеченности в проект
-- ============================================================

WITH
    {start_date:Date} AS p_start_date,
    {end_date:Date} AS p_end_date
SELECT
    project_id,
    sum(commits_count) AS commits_count,
    sum(messages_count) AS messages_count,
    sum(cards_created) AS cards_created,
    sum(cards_completed) AS cards_completed,
    sum(hours_credited) AS hours_credited,
    uniqExact(person_id) AS active_persons
FROM
(
    SELECT
        project_id,
        assumeNotNull(person_id) AS person_id,
        count() AS commits_count,
        toUInt64(0) AS messages_count,
        toUInt64(0) AS cards_created,
        toUInt64(0) AS cards_completed,
        toUInt64(0) AS hours_credited
    FROM normalized_model.gitlab_commits
    WHERE toDate(committed_at) BETWEEN p_start_date AND p_end_date
    GROUP BY project_id, person_id

    UNION ALL

    SELECT
        assumeNotNull(t.project_id) AS project_id,
        assumeNotNull(m.person_id) AS person_id,
        toUInt64(0) AS commits_count,
        countIf(m.event_name = 'message_created') AS messages_count,
        toUInt64(0) AS cards_created,
        toUInt64(0) AS cards_completed,
        toUInt64(0) AS hours_credited
    FROM normalized_model.zulip_messages AS m
    INNER JOIN normalized_model.zulip_stream_topics AS t
        ON m.stream_topic_id = t.stream_topic_id
    WHERE toDate(m.message_ts) BETWEEN p_start_date AND p_end_date
    GROUP BY project_id, person_id

    UNION ALL

    SELECT
        project_id,
        assumeNotNull(assignee_person_id) AS person_id,
        toUInt64(0) AS commits_count,
        toUInt64(0) AS messages_count,
        countIf(event_name = 'card_created') AS cards_created,
        countIf(is_completed = 1) AS cards_completed,
        sum(toUInt64(hours)) AS hours_credited
    FROM normalized_model.wekan_card_events
    WHERE toDate(event_ts) BETWEEN p_start_date AND p_end_date
    GROUP BY project_id, person_id
)
GROUP BY project_id
ORDER BY active_persons DESC, project_id;


-- ============================================================
-- Q06. Статистика участия в проектах
-- ============================================================

WITH {project_id:UInt64} AS p_project_id
SELECT
    p_project_id AS project_id,
    countDistinct(person_id) AS participants_count,
    countDistinctIf(person_id, project_role = 'student') AS students_count,
    countDistinctIf(person_id, project_role != 'student') AS staff_or_other_count,
    min(work_started_at) AS first_membership_start,
    max(work_ended_at) AS last_membership_end,
    groupUniqArray(project_status) AS observed_statuses
FROM normalized_model.project_memberships
WHERE project_id = p_project_id;


-- ============================================================
-- Q07. Когортный анализ, первые 50 студентов
-- ============================================================

WITH
    {cohort:String} AS p_cohort,
    {start_date:Date} AS p_start_date,
    {end_date:Date} AS p_end_date,
    cohort_persons AS
    (
        SELECT person_id
        FROM normalized_model.persons
        WHERE edu_group = p_cohort
          AND is_student = 1
        ORDER BY person_id
        LIMIT 50
    )
SELECT
    person_id,
    total_gitlab_commits AS gitlab_commits,
    total_zulip_activity AS zulip_activity,
    total_wekan_activity AS wekan_activity,
    total_gitlab_commits + total_zulip_activity + total_wekan_activity AS total_activity
FROM
(
    SELECT
        person_id,
        sum(gitlab_commits) AS total_gitlab_commits,
        sum(zulip_activity) AS total_zulip_activity,
        sum(wekan_activity) AS total_wekan_activity
    FROM
    (
        SELECT
            assumeNotNull(person_id) AS person_id,
            count() AS gitlab_commits,
            toUInt64(0) AS zulip_activity,
            toUInt64(0) AS wekan_activity
        FROM normalized_model.gitlab_commits
        WHERE person_id IN (SELECT person_id FROM cohort_persons)
          AND toDate(committed_at) BETWEEN p_start_date AND p_end_date
        GROUP BY person_id

        UNION ALL

        SELECT
            assumeNotNull(person_id) AS person_id,
            toUInt64(0) AS gitlab_commits,
            count() AS zulip_activity,
            toUInt64(0) AS wekan_activity
        FROM normalized_model.zulip_messages
        WHERE person_id IN (SELECT person_id FROM cohort_persons)
          AND toDate(message_ts) BETWEEN p_start_date AND p_end_date
        GROUP BY person_id

        UNION ALL

        SELECT
            assumeNotNull(assignee_person_id) AS person_id,
            toUInt64(0) AS gitlab_commits,
            toUInt64(0) AS zulip_activity,
            count() AS wekan_activity
        FROM normalized_model.wekan_card_events
        WHERE assignee_person_id IN (SELECT person_id FROM cohort_persons)
          AND toDate(event_ts) BETWEEN p_start_date AND p_end_date
        GROUP BY person_id
    )
    GROUP BY person_id
)
ORDER BY total_activity DESC, person_id;


-- ============================================================
-- Q08. Кросс-платформенная корреляция
-- ============================================================

WITH
    {start_date:Date} AS p_start_date,
    {end_date:Date} AS p_end_date
SELECT
    corr(gitlab_activity, zulip_activity) AS gitlab_zulip_corr,
    corr(gitlab_activity, wekan_activity) AS gitlab_wekan_corr,
    corr(zulip_activity, wekan_activity) AS zulip_wekan_corr
FROM
(
    SELECT
        date,
        person_id,
        sumIf(activity_count, platform = 'gitlab') AS gitlab_activity,
        sumIf(activity_count, platform = 'zulip') AS zulip_activity,
        sumIf(activity_count, platform = 'wekan') AS wekan_activity
    FROM
    (
        SELECT
            toDate(committed_at) AS date,
            assumeNotNull(person_id) AS person_id,
            'gitlab' AS platform,
            count() AS activity_count
        FROM normalized_model.gitlab_commits
        WHERE toDate(committed_at) BETWEEN p_start_date AND p_end_date
        GROUP BY date, person_id

        UNION ALL

        SELECT
            toDate(message_ts) AS date,
            assumeNotNull(person_id) AS person_id,
            'zulip' AS platform,
            count() AS activity_count
        FROM normalized_model.zulip_messages
        WHERE toDate(message_ts) BETWEEN p_start_date AND p_end_date
        GROUP BY date, person_id

        UNION ALL

        SELECT
            toDate(event_ts) AS date,
            assumeNotNull(assignee_person_id) AS person_id,
            'wekan' AS platform,
            count() AS activity_count
        FROM normalized_model.wekan_card_events
        WHERE toDate(event_ts) BETWEEN p_start_date AND p_end_date
        GROUP BY date, person_id
    )
    GROUP BY date, person_id
);


-- ============================================================
-- Q09. Ребра сети взаимодействий
-- ============================================================

WITH
    {start_date:Date} AS p_start_date,
    {end_date:Date} AS p_end_date,
    {top_n:UInt32} AS p_top_n,
    daily_topic_person AS
    (
        SELECT DISTINCT
            toDate(message_ts) AS date,
            stream_topic_id,
            assumeNotNull(person_id) AS person_id
        FROM normalized_model.zulip_messages
        WHERE toDate(message_ts) BETWEEN p_start_date AND p_end_date
          AND event_name = 'message_created'
    )
SELECT
    a.person_id AS source_person_id,
    b.person_id AS target_person_id,
    count() AS shared_topic_days
FROM daily_topic_person AS a
INNER JOIN daily_topic_person AS b
    ON a.date = b.date
   AND a.stream_topic_id = b.stream_topic_id
WHERE a.person_id < b.person_id
GROUP BY
    source_person_id,
    target_person_id
ORDER BY shared_topic_days DESC
LIMIT p_top_n;
