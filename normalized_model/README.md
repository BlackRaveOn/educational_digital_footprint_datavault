# Нормализованная модель

DDL сравнительной схемы находится в `normalized_model/ddl.sql`.

Основные сущности вынесены в общие таблицы: участники, проекты, учетные записи и участие в проектах. GitLab, Zulip и Wekan имеют собственные таблицы объектов и событий. В событиях сохраняются ссылки на общие сущности, когда такое сопоставление известно.

## Схема связей

```mermaid
erDiagram
    PERSONS ||--o{ PLATFORM_ACCOUNTS : имеет
    PERSONS ||--o{ PROJECT_MEMBERSHIPS : участвует
    PROJECTS ||--o{ PROJECT_MEMBERSHIPS : включает

    PROJECTS ||--o{ GITLAB_REPOSITORIES : содержит
    GITLAB_REPOSITORIES ||--o{ GITLAB_COMMITS : содержит_коммиты
    PLATFORM_ACCOUNTS ||--o{ GITLAB_COMMITS : автор_аккаунт
    PERSONS ||--o{ GITLAB_COMMITS : автор_участник

    PROJECTS ||--o{ ZULIP_STREAM_TOPICS : связан
    ZULIP_STREAM_TOPICS ||--o{ ZULIP_MESSAGES : содержит
    PLATFORM_ACCOUNTS ||--o{ ZULIP_MESSAGES : отправитель_аккаунт
    PERSONS ||--o{ ZULIP_MESSAGES : отправитель_участник

    PROJECTS ||--o{ WEKAN_CARDS : содержит
    WEKAN_CARDS ||--o{ WEKAN_CARD_EVENTS : содержит_события
    PLATFORM_ACCOUNTS ||--o{ WEKAN_CARD_EVENTS : аккаунт_исполнителя
    PERSONS ||--o{ WEKAN_CARD_EVENTS : участник_исполнитель
```

Эта схема нужна для парных запросов из `benchmark_queries/`: те же аналитические срезы строятся непосредственно по нормализованным таблицам, без отдельного слоя витрин.
