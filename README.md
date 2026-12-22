# Дополнительные материалы к статье «Модель долговременного хранения событийного цифрового следа проектной деятельности студентов на основе Data Vault 2.0»

Репозиторий содержит схемы ClickHouse, SQL-запросы, контролируемые входные данные, программы проверок и сохраненные протоколы. Модель предназначена для долговременного накопления цифрового следа GitLab, Zulip и Wekan, восстановления контекста событий и проверки воспроизводимости ранее полученных выводов. В образовательной аналитике такое хранение может служить основой мониторинга индивидуальной и командной активности за разные учебные периоды.

## Состав материалов и границы проверок

В репозитории разграничены прикладные структуры и специальные экспериментальные схемы. Последние создаются программами проверки и не являются полным прикладным DDL.

| Назначение | Data Vault | Нормализованное представление | Результат |
|---|---|---|---|
| Прикладное хранение и аналитический доступ | [33 базовые таблицы](datavault/ddl.sql) + [7 дополнительных](datavault/model_extensions.sql) = 40; [10 таблиц витрин](datamart/ddl.sql) отдельно | [10 таблиц](normalized_model/ddl.sql) | [Проверка создания и хранения](results/ddl_checks.json) |
| Интерпретация событий и проверка выводов | [26 таблиц](model_validation/dv_store.py) | [9 версионных таблиц](model_validation/reference_normalized.py) | [16 групп](results/model_checks.json) |
| Контрпримеры к упрощениям | Те же полные реализации | Те же полные реализации | [4 контрпримера](results/counterexample_checks.json) |
| Расширение схемы | 9 таблиц в начале каждого опыта | 8 таблиц в начале каждого опыта | [5 сценариев](results/evolution_checks.json) |

Программы семантической серии работают с контролируемыми записями, а не с исходным образовательным массивом. Создание полной прикладной схемы проверяется отдельно. Оценка времени аналитического доступа относится к реализованным вариантам запросов на массиве около 850 тыс. событий; она не является проверкой эквивалентности вычислений или преимуществ Data Vault как методологии.

## Навигация по статье

| Раздел, таблица или рисунок | Дополнительные материалы |
|---|---|
| § 2.1–2.2, рис. 1–2, табл. 2, формулы (1)–(2) | [Описание схемы](datavault/README.md), [контракт модели](datavault/MODEL_CONTRACT.md), [контракт проверок](model_validation/CONTRACT.md) |
| § 2.3–2.4, табл. 3 | [Методика и запуск проверок](model_validation/README.md), [протокол прикладных схем](results/ddl_checks.json) |
| § 3.1, табл. 4 | [Структурная эволюция](schema_evolution/model_evolution.md), [сохраненный протокол](results/evolution_checks.json) |
| § 3.1, табл. 5–6 (включая M10) | [Контролируемые входы](model_validation/fixtures.json), [семантический протокол](results/model_checks.json) |
| § 3.1, табл. 7 | [Описание контрпримеров](model_validation/COUNTEREXAMPLES.md), [протокол](results/counterexample_checks.json) |
| § 3.2, табл. 8 | [SQL и ограничения сопоставления](benchmark_queries/README.md), [сводные времена запросов](results/benchmark_summary.csv) |
| § 3.2, рис. 3, формулы (3)–(6) | [Сводные времена подготовки](results/preparation_summary.csv), [методика расчета и ограничения](results/BENCHMARK.md), [скрипт расчета](validation/calculate_summary.py) |
| § 4, табл. 9 | [Контракт модели](datavault/MODEL_CONTRACT.md) и [контрпримеры](model_validation/COUNTEREXAMPLES.md); сопоставление известных механизмов приведено в самой статье |

Четыре JSON-файла в `results/` — сохраненные протоколы выполненных проверок. CSV по производительности — сводка чисел из статьи, а не первичные логи измерений. Подробнее об их происхождении и ограничениях см. [BENCHMARK.md](results/BENCHMARK.md).

## 1. Data Vault 2.0

Полная прикладная схема описана в [datavault/README.md](datavault/README.md). Исходное событие, история контекстных соответствий и зарегистрированные утверждения хранятся отдельно. Сплошные связи ниже используются для восстановления контекста, пунктирные обозначают отдельно сохраненные утверждения и их основания (рис. 2 статьи).

```mermaid
flowchart LR
    subgraph A[Контекст участника]
        E1[Событие] -->|Исходная связь| A1[Учетная запись]
        A1 -->|Эпизоды и версии| P1[Участник]
        E1 -.->|Утверждение и основание| P1
    end
    subgraph B[Проектный контекст]
        E2[Событие] -->|Исходная связь| O2[Объект сервиса]
        O2 -->|Эпизоды и версии| P2[Учебный проект]
        E2 -.->|Утверждение и основание| P2
    end
```

Принадлежность учетной записи участнику и объекта сервиса проекту определяется по последней доступной версии каждого самостоятельного эпизода с учетом времени события. Все допустимые кандидаты сохраняются. Сохраненный вывод проверяется отдельно: его правило применяется к сведениям на исходный момент знания; для подтверждения требуется единственный кандидат, совпадающий с записанной целью. Подробные условия приведены в [контракте модели](datavault/MODEL_CONTRACT.md). Data Vault используется как единообразный способ размещения ключей, отношений и их истории; результаты не исключают других корректных реляционных представлений.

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

`normalized_model` — прикладная схема из 10 таблиц для дополнительной оценки аналитического доступа, а не нормализованный версионный эталон семантической или структурной серии. Для активности каждой платформы используются отдельные таблицы событий.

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

В `benchmark_queries/` лежат девять пар вариантов для одних и тех же аналитических задач. Восемь запросов Data Vault используют дневные витрины, Q06 обращается к историческим таблицам. Реализации различаются по отбору и подсчету событий, поэтому эквивалентность ответов всех пар не установлена. Подробности — в [описании запросов](benchmark_queries/README.md).

## 5. Изменение схемы

В [schema_evolution](schema_evolution/README.md) разграничены пять выполненных сценариев расширения малых схем и проектный анализ возможных изменений прикладных таблиц и запросов. Матрица не является протоколом выполненных экспериментов.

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

Для повторной проверки из корня репозитория, с Python 3.12 (новые протоколы рекомендуется писать отдельно от сохраненных):

```bash
python -m venv .venv
source .venv/bin/activate
python -m pip install -r model_validation/requirements.txt
mkdir -p validation/recheck
python model_validation/verify_model.py --output validation/recheck/model_checks.json
python model_validation/evolution_check.py --output validation/recheck/evolution_checks.json
python model_validation/verify_ddl.py --output validation/recheck/ddl_checks.json
python model_validation/verify_counterexamples.py --output validation/recheck/counterexample_checks.json
```

Сохраненные проверки выполнены во встроенном ClickHouse 26.11.1.1 через chDB 4.4.0. Для подключения к внешнему серверу предусмотрены `CH_URL`, `CH_USER` и `CH_PASSWORD`; этот вариант не использовался при получении сохраненных протоколов. Программы создают отдельные проверочные базы и удаляют их после выполнения.

| Протокол | Содержание |
| --- | --- |
| [model_checks.json](results/model_checks.json) | 16 групп семантических проверок, 20 заданных снимков и 28 вариантов ошибочного входа. |
| [evolution_checks.json](results/evolution_checks.json) | Пять сценариев расширения двух схем. |
| [ddl_checks.json](results/ddl_checks.json) | Создание 60 прикладных таблиц и четыре проверки хранения. |
| [counterexample_checks.json](results/counterexample_checks.json) | Четыре контрпримера к упрощениям правил на входах семантической серии. |

Для однократного диагностического сбора ответов с заполненного сервера предусмотрен [validation/collect_results.py](validation/collect_results.py). Он не воспроизводит полную серию измерений времени и не устанавливает эквивалентность ответов. Настройка описана в [validation/README.md](validation/README.md).

## Расчет показателей из таблицы 8

Для пересчета формул (3)–(6) достаточно Python без дополнительных зависимостей, подключения к СУБД и исходного образовательного массива:

```bash
python validation/calculate_summary.py
python validation/calculate_summary.py --curve-output validation/figure3_points.csv
```

Подробности: [results/BENCHMARK.md](results/BENCHMARK.md).

## Доступность данных

В репозитории опубликованы контролируемые входные данные (`model_validation/fixtures.json`) и протоколы проверок. Исходный образовательный массив, учетные данные серверов и выгрузки с внутренними идентификаторами не входят в состав материалов. При повторном сборе результатов на заполненном сервере перед публикацией необходимо проверить допустимость распространения выгрузок.
