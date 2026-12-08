# Аналитические витрины

DDL находится в `datamart/ddl.sql`. Витрины сгруппированы по источникам: GitLab, Zulip и Wekan.

## Схема связей

```mermaid
erDiagram
    GITLAB_DAILY_SUMMARY }o--|| GITLAB_USER_SUMMARY : person_hk
    GITLAB_DAILY_SUMMARY }o--|| GITLAB_REPOSITORY_SUMMARY : repository_hk

    ZULIP_DAILY_SUMMARY }o--|| ZULIP_USER_SUMMARY : person_hk
    ZULIP_DAILY_SUMMARY }o--|| ZULIP_STREAM_TOPIC_SUMMARY : stream_topic_hk

    WEKAN_DAILY_SUMMARY }o--|| WEKAN_USER_SUMMARY : assignee_hk
    WEKAN_DAILY_SUMMARY }o--|| WEKAN_PROJECT_SUMMARY : project_hk
    WEKAN_CARD_STATUS_SUMMARY }o--|| WEKAN_USER_SUMMARY : assignee_hk
    WEKAN_CARD_STATUS_SUMMARY }o--|| WEKAN_PROJECT_SUMMARY : project_hk
```

## GitLab

- `gitlab_daily_summary` — активность участника по дням, проектам и репозиториям;
- `gitlab_user_summary` — итоговые показатели по участнику;
- `gitlab_repository_summary` — показатели по репозиторию.

## Zulip

- `zulip_daily_summary` — сообщения и другая активность по дням, участникам и темам;
- `zulip_user_summary` — показатели по участнику;
- `zulip_stream_topic_summary` — показатели по каналу и теме.

## Wekan

- `wekan_daily_summary` — изменения карточек по дням, исполнителям и проектам;
- `wekan_user_summary` — показатели по исполнителю;
- `wekan_project_summary` — показатели по проекту;
- `wekan_card_status_summary` — сводные записи по статусам карточки с полем `last_status_at`.

## Версии строк и актуальное состояние

Витрины используют `ReplacingMergeTree(created_at)`: замена версий относится к одинаковому полному ключу `ORDER BY`, а до слияния частей несколько версий могут быть видны одновременно. Для согласованного результата нужен фиксированный снимок с одной версией на ключ либо явный выбор нужной версии при чтении. Правила расчёта счётчиков и обновления витрин должен задавать ETL; DDL их не реализует.

У `wekan_card_status_summary` ключ — `(project_hk, assignee_hk, task_card_hk, card_status)`. Разные статусы образуют разные ключи и могут сохраняться одновременно даже при чтении с `FINAL`; версию одинакового ключа определяет `created_at`, а не `last_status_at`. Для получения одного актуального статуса после выбора согласованных версий нужен отдельный выбор по `last_status_at`, согласованная гранулярность карточки и правило разрешения равных времён. Следует также определить, как учитывать смену проекта или исполнителя.
