# Нормализованная модель

В [ddl.sql](ddl.sql) описана прикладная нормализованная схема из 10 таблиц, используемая для прямого аналитического доступа. Она не совпадает с двумя самостоятельными экспериментальными представлениями:

| Представление | Таблиц | Назначение |
|---|---:|---|
| `normalized_model/ddl.sql` | 10 | Прикладная схема и запросы Q01–Q09 |
| [reference_normalized.py](../model_validation/reference_normalized.py) | 9 | Независимая версионная реализация правил интерпретации |
| [evolution_check.py](../model_validation/evolution_check.py) | 8 в начале опыта | Структурные сценарии с одинаковыми требованиями к истории в обеих схемах |

Семантические и структурные проверки проводились на отдельных таблицах, создаваемых соответствующими программами. Прикладной DDL проверялся отдельно; таблицы текущего состояния не обеспечивают полную историю соответствий сами по себе.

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

Эта схема используется для девяти вариантов запросов к нормализованным таблицам без отдельного слоя витрин. Аналитические задачи соответствуют задачам конфигурации Data Vault, но эквивалентность результатов всех пар не установлена. См. [описание запросов](../benchmark_queries/README.md) и [сводные результаты](../results/BENCHMARK.md).
