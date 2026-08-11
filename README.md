# Дополнительные материалы к статье «Модель долговременного хранения образовательного цифрового следа на основе Data Vault 2.0»

Здесь собраны схемы и SQL-запросы, на которые ссылается статья. Все примеры рассчитаны на ClickHouse.

В проекте три варианта представления данных:

1. `datavault` — исторический слой Data Vault 2.0;
2. `datamart` — витрины для запросов по GitLab, Zulip и Wekan;
3. `normalized_model` — нормализованная схема, с которой сравнивался основной вариант.

DDL каждой схемы находится в отдельном `ddl.sql`.

```text
educational_digital_footprint/
├── README.md
├── datavault/
│   ├── ddl.sql
│   └── README.md
├── datamart/
│   ├── ddl.sql
│   └── README.md
├── normalized_model/
│   ├── ddl.sql
│   └── README.md
├── benchmark_queries/
│   ├── data_vault_based_queries.sql
│   ├── normalized_baseline_queries.sql
│   └── README.md
└── schema_evolution/
    ├── README.md
    ├── traceability_matrix.md
    └── traceability_matrix.csv
```

## 1. Data Vault 2.0

Полная схема приведена в `datavault/README.md`. В ее центре находятся участник, учебный проект, платформенная учетная запись и событие. Объекты GitLab, Zulip и Wekan связаны с этим контекстом отдельными Hubs и Links.

```mermaid
flowchart LR
    HP[Участник]
    HPR[Проект]
    HPL[Платформа]
    HPA[Учетная запись]
    HAE[Событие активности]
    SAT[Сателлиты]

    HP --> HPA
    HPL --> HPA
    HP --> HPR
    HAE --> HP
    HAE --> HPR
    HAE --> SAT
```

## 2. Витрины

В `datamart` лежат подготовленные таблицы для регулярной аналитики. Они используют те же ключи, что и исторический слой: `person_hk`, `project_hk`, `repository_hk`, `stream_topic_hk` и `task_card_hk`.

```mermaid
erDiagram
    GITLAB_DAILY_SUMMARY }o--|| GITLAB_USER_SUMMARY : person_hk
    GITLAB_DAILY_SUMMARY }o--|| GITLAB_REPOSITORY_SUMMARY : repository_hk
    GITLAB_REPOSITORY_SUMMARY }o--|| GITLAB_USER_SUMMARY : aggregated_authors

    ZULIP_DAILY_SUMMARY }o--|| ZULIP_USER_SUMMARY : person_hk
    ZULIP_DAILY_SUMMARY }o--|| ZULIP_STREAM_TOPIC_SUMMARY : stream_topic_hk
    ZULIP_STREAM_TOPIC_SUMMARY }o--|| ZULIP_USER_SUMMARY : first_last_authors

    WEKAN_DAILY_SUMMARY }o--|| WEKAN_USER_SUMMARY : assignee_hk
    WEKAN_DAILY_SUMMARY }o--|| WEKAN_PROJECT_SUMMARY : project_hk
    WEKAN_CARD_STATUS_SUMMARY }o--|| WEKAN_PROJECT_SUMMARY : project_hk
    WEKAN_CARD_STATUS_SUMMARY }o--|| WEKAN_USER_SUMMARY : assignee_hk
```

## 3. Нормализованная схема

`normalized_model` хранит те же предметные сущности обычными реляционными таблицами. Для активности каждой платформы используются отдельные таблицы событий.

```mermaid
erDiagram
    PERSONS ||--o{ PLATFORM_ACCOUNTS : имеет
    PERSONS ||--o{ PROJECT_MEMBERSHIPS : участвует
    PROJECTS ||--o{ PROJECT_MEMBERSHIPS : включает

    PROJECTS ||--o{ GITLAB_REPOSITORIES : содержит
    GITLAB_REPOSITORIES ||--o{ GITLAB_COMMITS : содержит_коммиты
    PLATFORM_ACCOUNTS ||--o{ GITLAB_COMMITS : автор_аккаунт
    PERSONS ||--o{ GITLAB_COMMITS : автор_участник

    ZULIP_STREAM_TOPICS ||--o{ ZULIP_MESSAGES : содержит
    PLATFORM_ACCOUNTS ||--o{ ZULIP_MESSAGES : отправитель_аккаунт
    PERSONS ||--o{ ZULIP_MESSAGES : отправитель_участник
    PROJECTS ||--o{ ZULIP_STREAM_TOPICS : связан

    PROJECTS ||--o{ WEKAN_CARDS : содержит
    WEKAN_CARDS ||--o{ WEKAN_CARD_EVENTS : содержит_события
    PLATFORM_ACCOUNTS ||--o{ WEKAN_CARD_EVENTS : аккаунт_исполнителя
    PERSONS ||--o{ WEKAN_CARD_EVENTS : участник_исполнитель
```

## 4. Запросы

В `benchmark_queries/` лежат девять пар запросов. Для каждой аналитической операции есть вариант через витрины Data Vault и вариант по нормализованным таблицам. Соответствие Q01–Q09 описано в `benchmark_queries/README.md`.

## 5. Изменение схемы

В `schema_evolution/` разобраны пять изменений, которые типичны для такого хранилища: новая платформа, новый тип события, новый атрибут, новая связь и необходимость хранить историю атрибута. Матрица показывает, какие объекты приходится менять или добавлять в каждой схеме.

## Создание схем

```bash
clickhouse-client --multiquery < datavault/ddl.sql
clickhouse-client --multiquery < datamart/ddl.sql
clickhouse-client --multiquery < normalized_model/ddl.sql
```

В DDL используются `MergeTree` и `ReplacingMergeTree`.
