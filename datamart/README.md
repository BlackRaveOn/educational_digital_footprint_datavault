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
- `wekan_card_status_summary` — последнее зафиксированное состояние карточки.
