# Дополнительные материалы к статье «Модель долговременного хранения событийного цифрового следа проектной деятельности студентов на основе Data Vault 2.0»

Здесь собраны схемы, SQL-запросы и программы проверки, на которые ссылается статья. Все примеры рассчитаны на ClickHouse.

В проекте три варианта представления данных:

1. `datavault` — исторический слой Data Vault 2.0;
2. `datamart` — витрины для запросов по GitLab, Zulip и Wekan;
3. `normalized_model` — нормализованная схема, с которой сравнивался основной вариант.

DDL каждой схемы находится в отдельном `ddl.sql`.

```text
educational_digital_footprint_datavault/
├── README.md
├── datavault/
│   ├── ddl.sql
│   ├── model_extensions.sql
│   ├── MODEL_CONTRACT.md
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
├── schema_evolution/
│   ├── README.md
│   ├── model_evolution.md
│   ├── traceability_matrix.md
│   └── traceability_matrix.csv
├── model_validation/
│   ├── README.md
│   ├── CONTRACT.md
│   ├── COUNTEREXAMPLES.md
│   ├── fixtures.json
│   └── requirements.txt
├── results/
└── validation/
```

## 1. Data Vault 2.0

Полная схема приведена в [datavault/README.md](datavault/README.md). В ее центре находятся участник, учебный проект, платформенная учетная запись и событие. Объекты GitLab, Zulip и Wekan связаны с этим контекстом отдельными Hubs и Links.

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

В `benchmark_queries/` лежат девять пар запросов. Для каждой аналитической операции есть вариант в контуре Data Vault с витринами и вариант по нормализованным таблицам. Соответствие Q01–Q09 описано в `benchmark_queries/README.md`.

## 5. Изменение схемы

В `schema_evolution/` разобраны пять изменений, которые типичны для такого хранилища: новая платформа, новый тип события, новый атрибут, новая связь и необходимость хранить историю атрибута. Матрица показывает, какие объекты приходится менять или добавлять в каждой схеме.

## Создание схем

```bash
clickhouse-client --multiquery < datavault/ddl.sql
clickhouse-client --multiquery < datavault/model_extensions.sql
clickhouse-client --multiquery < datamart/ddl.sql
clickhouse-client --multiquery < normalized_model/ddl.sql
```

В DDL используются `MergeTree` и `ReplacingMergeTree`.


## Проверки модели

В [model_validation](model_validation/README.md) находятся программы проверки истории соответствий, воспроизводимости сохраненных выводов, расширения схемы и создания прикладных таблиц. Для семантических проверок используются два представления: Data Vault и самостоятельная нормализованная версионная модель. Правила описаны в [контракте модели](datavault/MODEL_CONTRACT.md) и [контракте проверок](model_validation/CONTRACT.md).

Из корня репозитория, с Python 3.12:

```bash
python -m venv .venv
source .venv/bin/activate
python -m pip install -r model_validation/requirements.txt
python model_validation/verify_model.py --output results/model_checks.json
python model_validation/evolution_check.py --output results/evolution_checks.json
python model_validation/verify_ddl.py --output results/ddl_checks.json
python model_validation/verify_counterexamples.py --output results/counterexample_checks.json
```

По умолчанию SQL выполняется во встроенном ClickHouse через chDB. Для подключения к серверу ClickHouse используются `CH_URL`, `CH_USER` и `CH_PASSWORD`. Программы создают отдельные проверочные базы и удаляют их после выполнения.

| Протокол | Содержание |
| --- | --- |
| [model_checks.json](results/model_checks.json) | 16 групп семантических проверок, 20 заданных снимков и 28 вариантов ошибочного входа. |
| [evolution_checks.json](results/evolution_checks.json) | Пять сценариев расширения двух схем. |
| [ddl_checks.json](results/ddl_checks.json) | Создание 60 прикладных таблиц и четыре проверки хранения. |
| [counterexample_checks.json](results/counterexample_checks.json) | Четыре контрпримера к упрощениям правил на входах семантической серии. |

Для сбора ответов и времени выполнения аналитических запросов с заполненного сервера предусмотрен [validation/collect_results.py](validation/collect_results.py). Настройка описана в [validation/README.md](validation/README.md).
