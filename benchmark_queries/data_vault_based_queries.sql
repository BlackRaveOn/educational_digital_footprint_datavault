-- Запросы Q01-Q09 для Data Vault + витрины.
-- Параметры ClickHouse:
-- {person_hk:UInt64}, {project_hk:UInt64}, {start_date:Date}, {end_date:Date},
-- {cohort:String}, {top_n:UInt32}
-- Парная версия: normalized_baseline_queries.sql.

-- ============================================================
-- Q01. Временная шкала активности студента, окно 30 дней
-- ============================================================

WITH
    {person_hk:UInt64} AS p_person_hk,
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
        date AS activity_date,
        'gitlab' AS platform,
        commits_count AS activity_count,
        commits_count,
        toUInt64(0) AS messages_count,
        toUInt64(0) AS cards_created,
        toUInt64(0) AS cards_completed,
        toUInt64(0) AS hours_credited
    FROM datamart.gitlab_daily_summary
    WHERE person_hk = p_person_hk
      AND date BETWEEN p_start_date AND p_end_date

    UNION ALL

    SELECT
        date AS activity_date,
        'zulip' AS platform,
        total_activity AS activity_count,
        toUInt64(0) AS commits_count,
        message_created_count AS messages_count,
        toUInt64(0) AS cards_created,
        toUInt64(0) AS cards_completed,
        toUInt64(0) AS hours_credited
    FROM datamart.zulip_daily_summary
    WHERE person_hk = p_person_hk
      AND date BETWEEN p_start_date AND p_end_date

    UNION ALL

    SELECT
        date AS activity_date,
        'wekan' AS platform,
        created_count + completed_count + status_change_count AS activity_count,
        toUInt64(0) AS commits_count,
        toUInt64(0) AS messages_count,
        created_count AS cards_created,
        completed_count AS cards_completed,
        hours_credited
    FROM datamart.wekan_daily_summary
    WHERE assignee_hk = p_person_hk
      AND date BETWEEN p_start_date AND p_end_date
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
    uniqExact(person_hk) AS active_persons
FROM
(
    SELECT
        toStartOfWeek(date, 1) AS week_start,
        'gitlab' AS platform,
        person_hk,
        commits_count AS activity_count
    FROM datamart.gitlab_daily_summary
    WHERE date BETWEEN p_start_date AND p_end_date

    UNION ALL

    SELECT
        toStartOfWeek(date, 1) AS week_start,
        'zulip' AS platform,
        person_hk,
        total_activity AS activity_count
    FROM datamart.zulip_daily_summary
    WHERE date BETWEEN p_start_date AND p_end_date

    UNION ALL

    SELECT
        toStartOfWeek(date, 1) AS week_start,
        'wekan' AS platform,
        assignee_hk AS person_hk,
        created_count + completed_count + status_change_count AS activity_count
    FROM datamart.wekan_daily_summary
    WHERE date BETWEEN p_start_date AND p_end_date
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
    uniqExact(person_hk) AS active_persons,
    uniqExact(project_hk) AS active_projects
FROM
(
    SELECT
        toStartOfMonth(date) AS month_start,
        'gitlab' AS platform,
        person_hk,
        project_hk,
        commits_count AS activity_count
    FROM datamart.gitlab_daily_summary
    WHERE date BETWEEN p_start_date AND p_end_date

    UNION ALL

    SELECT
        toStartOfMonth(z.date) AS month_start,
        'zulip' AS platform,
        z.person_hk,
        l.project_hk,
        z.total_activity AS activity_count
    FROM datamart.zulip_daily_summary AS z
    LEFT JOIN datavault.l_project_stream_topic AS l
        ON z.stream_topic_hk = l.stream_topic_hk
    WHERE z.date BETWEEN p_start_date AND p_end_date

    UNION ALL

    SELECT
        toStartOfMonth(date) AS month_start,
        'wekan' AS platform,
        assignee_hk AS person_hk,
        project_hk,
        created_count + completed_count + status_change_count AS activity_count
    FROM datamart.wekan_daily_summary
    WHERE date BETWEEN p_start_date AND p_end_date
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
    uniqExact(person_hk) AS active_persons
FROM
(
    SELECT
        'gitlab' AS platform,
        person_hk,
        commits_count AS activity_count
    FROM datamart.gitlab_daily_summary
    WHERE date BETWEEN p_start_date AND p_end_date

    UNION ALL

    SELECT
        'zulip' AS platform,
        person_hk,
        total_activity AS activity_count
    FROM datamart.zulip_daily_summary
    WHERE date BETWEEN p_start_date AND p_end_date

    UNION ALL

    SELECT
        'wekan' AS platform,
        assignee_hk AS person_hk,
        created_count + completed_count + status_change_count AS activity_count
    FROM datamart.wekan_daily_summary
    WHERE date BETWEEN p_start_date AND p_end_date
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
    project_hk,
    sum(commits_count) AS commits_count,
    sum(messages_count) AS messages_count,
    sum(cards_created) AS cards_created,
    sum(cards_completed) AS cards_completed,
    sum(hours_credited) AS hours_credited,
    uniqExact(person_hk) AS active_persons
FROM
(
    SELECT
        project_hk,
        person_hk,
        commits_count,
        toUInt64(0) AS messages_count,
        toUInt64(0) AS cards_created,
        toUInt64(0) AS cards_completed,
        toUInt64(0) AS hours_credited
    FROM datamart.gitlab_daily_summary
    WHERE date BETWEEN p_start_date AND p_end_date

    UNION ALL

    SELECT
        l.project_hk,
        z.person_hk,
        toUInt64(0) AS commits_count,
        z.message_created_count AS messages_count,
        toUInt64(0) AS cards_created,
        toUInt64(0) AS cards_completed,
        toUInt64(0) AS hours_credited
    FROM datamart.zulip_daily_summary AS z
    INNER JOIN datavault.l_project_stream_topic AS l
        ON z.stream_topic_hk = l.stream_topic_hk
    WHERE z.date BETWEEN p_start_date AND p_end_date

    UNION ALL

    SELECT
        project_hk,
        assignee_hk AS person_hk,
        toUInt64(0) AS commits_count,
        toUInt64(0) AS messages_count,
        created_count AS cards_created,
        completed_count AS cards_completed,
        hours_credited
    FROM datamart.wekan_daily_summary
    WHERE date BETWEEN p_start_date AND p_end_date
)
GROUP BY project_hk
ORDER BY active_persons DESC, project_hk;


-- ============================================================
-- Q06. Статистика участия в проектах
-- ============================================================

WITH {project_hk:UInt64} AS p_project_hk
SELECT
    p_project_hk AS project_hk,
    countDistinct(l.person_hk) AS participants_count,
    countDistinctIf(l.person_hk, s.project_role = 'student') AS students_count,
    countDistinctIf(l.person_hk, s.project_role != 'student') AS staff_or_other_count,
    min(s.work_started_at) AS first_membership_start,
    max(s.work_ended_at) AS last_membership_end,
    groupUniqArray(s.project_status) AS observed_statuses
FROM datavault.l_person_project AS l
LEFT JOIN datavault.s_person_project_membership AS s
    ON l.link_hk = s.link_hk
WHERE l.project_hk = p_project_hk;


-- ============================================================
-- Q07. Когортный анализ, первые 50 студентов
-- ============================================================

WITH
    {cohort:String} AS p_cohort,
    {start_date:Date} AS p_start_date,
    {end_date:Date} AS p_end_date,
    cohort_persons AS
    (
        SELECT person_hk
        FROM datavault.s_person_profile
        WHERE edu_group = p_cohort
          AND is_student = 1
        ORDER BY person_hk
        LIMIT 50
    )
SELECT
    person_hk,
    total_gitlab_commits AS gitlab_commits,
    total_zulip_activity AS zulip_activity,
    total_wekan_activity AS wekan_activity,
    total_gitlab_commits + total_zulip_activity + total_wekan_activity AS total_activity
FROM
(
    SELECT
        person_hk,
        sum(gitlab_commits) AS total_gitlab_commits,
        sum(zulip_activity) AS total_zulip_activity,
        sum(wekan_activity) AS total_wekan_activity
    FROM
    (
        SELECT
            person_hk,
            commits_count AS gitlab_commits,
            toUInt64(0) AS zulip_activity,
            toUInt64(0) AS wekan_activity
        FROM datamart.gitlab_daily_summary
        WHERE person_hk IN (SELECT person_hk FROM cohort_persons)
          AND date BETWEEN p_start_date AND p_end_date

        UNION ALL

        SELECT
            person_hk,
            toUInt64(0) AS gitlab_commits,
            total_activity AS zulip_activity,
            toUInt64(0) AS wekan_activity
        FROM datamart.zulip_daily_summary
        WHERE person_hk IN (SELECT person_hk FROM cohort_persons)
          AND date BETWEEN p_start_date AND p_end_date

        UNION ALL

        SELECT
            assignee_hk AS person_hk,
            toUInt64(0) AS gitlab_commits,
            toUInt64(0) AS zulip_activity,
            created_count + completed_count + status_change_count AS wekan_activity
        FROM datamart.wekan_daily_summary
        WHERE assignee_hk IN (SELECT person_hk FROM cohort_persons)
          AND date BETWEEN p_start_date AND p_end_date
    )
    GROUP BY person_hk
)
ORDER BY total_activity DESC, person_hk;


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
        person_hk,
        sumIf(activity_count, platform = 'gitlab') AS gitlab_activity,
        sumIf(activity_count, platform = 'zulip') AS zulip_activity,
        sumIf(activity_count, platform = 'wekan') AS wekan_activity
    FROM
    (
        SELECT
            date,
            person_hk,
            'gitlab' AS platform,
            commits_count AS activity_count
        FROM datamart.gitlab_daily_summary
        WHERE date BETWEEN p_start_date AND p_end_date

        UNION ALL

        SELECT
            date,
            person_hk,
            'zulip' AS platform,
            total_activity AS activity_count
        FROM datamart.zulip_daily_summary
        WHERE date BETWEEN p_start_date AND p_end_date

        UNION ALL

        SELECT
            date,
            assignee_hk AS person_hk,
            'wekan' AS platform,
            created_count + completed_count + status_change_count AS activity_count
        FROM datamart.wekan_daily_summary
        WHERE date BETWEEN p_start_date AND p_end_date
    )
    GROUP BY date, person_hk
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
            date,
            stream_topic_hk,
            person_hk
        FROM datamart.zulip_daily_summary
        WHERE date BETWEEN p_start_date AND p_end_date
          AND message_created_count > 0
    )
SELECT
    a.person_hk AS source_person_hk,
    b.person_hk AS target_person_hk,
    count() AS shared_topic_days
FROM daily_topic_person AS a
INNER JOIN daily_topic_person AS b
    ON a.date = b.date
   AND a.stream_topic_hk = b.stream_topic_hk
WHERE a.person_hk < b.person_hk
GROUP BY
    source_person_hk,
    target_person_hk
ORDER BY shared_topic_days DESC
LIMIT p_top_n;
