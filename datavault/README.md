# Data Vault 2.0

Прикладной исторический слой включает [ddl.sql](ddl.sql) (8 хабов, 10 связей, 15 сателлитов) и [model_extensions.sql](model_extensions.sql) (1 связь и 6 сателлитов). Итого 40 таблиц: 8 хабов, 11 связей, 21 сателлит. Дополнение сохраняет исходные таблицы. Предметная семантика описана в [MODEL_CONTRACT.md](MODEL_CONTRACT.md).

Для проверки правил используются отдельные 26 таблиц H/L/S, создаваемые [dv_store.py](../model_validation/dv_store.py); для расширения — отдельная исходная схема из 9 таблиц в [evolution_check.py](../model_validation/evolution_check.py). Создание полных прикладных таблиц проверяется отдельно в [verify_ddl.py](../model_validation/verify_ddl.py).

В схеме используются обычные для Data Vault структуры:

- **Hubs** — устойчивые ключи сущностей;
- **Links** — связи между ними;
- **Satellites** — свойства и их история.

## 1. Участник, учетные записи и проект

```mermaid
flowchart LR
    subgraph Hubs
        HP[H_PERSON]
        HPL[H_PLATFORM]
        HPA[H_PLATFORM_ACCOUNT]
        HPR[H_PROJECT]
        HR[H_REPOSITORY]
        HST[H_STREAM_TOPIC]
        HTC[H_TASK_CARD]
    end

    subgraph Links
        LPPA[L_PERSON_PLATFORM_ACCOUNT]
        LPP[L_PERSON_PROJECT]
        LPR[L_PROJECT_REPOSITORY]
        LPST[L_PROJECT_STREAM_TOPIC]
        LPTC[L_PROJECT_TASK_CARD]
    end

    HP --> LPPA
    HPA --> LPPA
    HPL --> HPA

    HP --> LPP
    HPR --> LPP

    HPR --> LPR
    HR --> LPR

    HPR --> LPST
    HST --> LPST

    HPR --> LPTC
    HTC --> LPTC
```

`H_PERSON` соответствует участнику, а `H_PLATFORM_ACCOUNT` — учетной записи в конкретном сервисе. Между ними находится `L_PERSON_PLATFORM_ACCOUNT`. Базовый сателлит `S_PERSON_PLATFORM_ACCOUNT_EFFECTIVITY` сохраняется; для самостоятельных исправляемых эпизодов в дополнении введен `S_PERSON_PLATFORM_ACCOUNT_EPISODE`. Идентичность эпизода и согласованность записей должен обеспечивать процесс загрузки.

Для участия в проекте используется `L_PERSON_PROJECT`. Роль, статус и даты участия не входят в Link и записываются в `S_PERSON_PROJECT_MEMBERSHIP`.

Репозиторий, тема Zulip и карточка задачи связаны с учебным проектом через `L_PROJECT_REPOSITORY`, `L_PROJECT_STREAM_TOPIC` и `L_PROJECT_TASK_CARD`. В дополнении каждой из этих связей соответствует сателлит эпизодов. Участие студента в проекте само по себе не определяет автора или проект события.

### Ключи объектов платформ

Идентификаторы репозитория, темы, карточки или аккаунта уникальны только внутри своего источника. Поэтому в `H_PLATFORM_ACCOUNT`, `H_REPOSITORY`, `H_STREAM_TOPIC`, `H_TASK_CARD` и `H_ACTIVITY_EVENT` ключ объекта строится с учетом `platform_hk`.

В данном DDL `platform_hk` — часть пространства бизнес-ключа, а не изменяемый атрибут. Отдельный Link с платформой нужен только тогда, когда само отношение с платформой становится самостоятельным объектом истории.

## 2. Событие и его контекст

```mermaid
flowchart LR
    E[H_ACTIVITY_EVENT] --> LA[L_ACTIVITY_ACCOUNT]
    LA --> A[H_PLATFORM_ACCOUNT]
    A --> LPA[L_PERSON_PLATFORM_ACCOUNT]
    LPA --> P[H_PERSON]
    LPA --> SPA[S_PERSON_PLATFORM_ACCOUNT_EPISODE]
    E --> LO[L_ACTIVITY_REPOSITORY / STREAM_TOPIC / TASK_CARD]
    LO --> O[Репозиторий / тема / карточка]
    O --> LP[L_PROJECT_REPOSITORY / STREAM_TOPIC / TASK_CARD]
    LP --> PR[H_PROJECT]
    LP --> SP[Сателлит эпизодов связи с проектом]
    E -.-> LAA[L_ACTIVITY_ACTOR]
    LAA -.-> P
    LAA --> SA[S_ACTIVITY_ACTOR_ASSERTION]
    E -.-> LAP[L_ACTIVITY_PROJECT]
    LAP -.-> PR
    LAP --> SAP[S_ACTIVITY_PROJECT_ASSERTION]
```

`H_ACTIVITY_EVENT` хранит ключ атомарного действия. Неизменяемая связь с исходной учетной записью записывается в `L_ACTIVITY_ACCOUNT`, а с объектом сервиса — в `L_ACTIVITY_REPOSITORY`, `L_ACTIVITY_STREAM_TOPIC` или `L_ACTIVITY_TASK_CARD`. В проверяемом классе у события одна исходная учетная запись и не более одного объекта сервиса.

`L_ACTIVITY_ACTOR` (событие, участник, аккаунт) и `L_ACTIVITY_PROJECT` (событие, проект) содержат зарегистрированные утверждения. Их основания хранятся в дополнительных сателлитах; эти записи не подменяют восстановленный по истории соответствий контекст. Смысл утверждения о проекте действия отличают от проекта, связанного с объектом сервиса.

| Дополнительная таблица | Назначение |
|---|---|
| `L_ACTIVITY_ACCOUNT` | Независимая от установленного участника исходная связь события с аккаунтом |
| `S_PERSON_PLATFORM_ACCOUNT_EPISODE` | Версии эпизодов принадлежности аккаунта участнику |
| `S_PROJECT_REPOSITORY_EPISODE` | Версии эпизодов связи репозитория с проектом |
| `S_PROJECT_STREAM_TOPIC_EPISODE` | Версии эпизодов связи темы с проектом |
| `S_PROJECT_TASK_CARD_EPISODE` | Версии эпизодов связи карточки с проектом |
| `S_ACTIVITY_ACTOR_ASSERTION` | Версии и основания утверждений об участнике |
| `S_ACTIVITY_PROJECT_ASSERTION` | Версии и основания утверждений о проекте |

Для восстановления контекста сначала выбирается последняя доступная версия каждого эпизода, затем учитываются отзыв и интервал действия. При неоднозначности сохраняются все кандидаты. Для проверки вывода используются сохраненный момент знания и идентификатор исходного правила. Проверены два фиксированных правила (`account_history_v1`, `object_history_v1`), но не смена версий одного правила. См. [контракт модели](MODEL_CONTRACT.md).

## 3. Сателлиты

На диаграмме ниже показаны 15 базовых сателлитов; шесть дополнительных перечислены в таблице предыдущего подраздела.

```mermaid
flowchart LR
    HP[H_PERSON] --> SPP[S_PERSON_PROFILE]
    HP --> SPE[S_PERSON_EMAIL_HASH]

    HPL[H_PLATFORM] --> SPL[S_PLATFORM_ATTRIBUTES]
    HPR[H_PROJECT] --> SPA[S_PROJECT_ATTRIBUTES]
    HPA[H_PLATFORM_ACCOUNT] --> SPAA[S_PLATFORM_ACCOUNT_ATTRIBUTES]
    HR[H_REPOSITORY] --> SRA[S_REPOSITORY_ATTRIBUTES]
    HST[H_STREAM_TOPIC] --> SSTA[S_STREAM_TOPIC_ATTRIBUTES]
    HTC[H_TASK_CARD] --> STCA[S_TASK_CARD_ATTRIBUTES]

    LPPA[L_PERSON_PLATFORM_ACCOUNT] --> SPPAE[S_PERSON_PLATFORM_ACCOUNT_EFFECTIVITY]
    LPP[L_PERSON_PROJECT] --> SPPM[S_PERSON_PROJECT_MEMBERSHIP]

    HAE[H_ACTIVITY_EVENT] --> SAEA[S_ACTIVITY_EVENT_ATTRIBUTES]
    HAE --> SGCD[S_GITLAB_COMMIT_DETAILS]
    HAE --> SZMD[S_ZULIP_MESSAGE_DETAILS]
    HAE --> SWCD[S_WEKAN_CARD_EVENT_DETAILS]
    HAE --> SAEM[S_ACTIVITY_EVENT_METRICS]
```

Профиль участника, свойства проекта и метаданные объектов платформ находятся в сателлитах соответствующих Hubs. Отдельные сателлиты связей предусмотрены для сопоставления участника с учетной записью и для параметров участия в проекте.

Поля событий не сведены в одну таблицу: данные коммита находятся в `S_GITLAB_COMMIT_DETAILS`, сообщения — в `S_ZULIP_MESSAGE_DETAILS`, изменения карточек — в `S_WEKAN_CARD_EVENT_DETAILS`. Общие числовые показатели вынесены в `S_ACTIVITY_EVENT_METRICS`.

## Условия сохранения и чтения истории

История сохраняется при условии, что ETL записывает изменения как отдельные строки с различимыми ключами версий, сохраняет необходимые прежние версии и согласованно обрабатывает повторную доставку. DDL не обнаруживает изменения, не создаёт новые версии автоматически и не проверяет полноту истории. Уникальность Hubs/Links и корректность ссылок также требуют контроля загрузки.

В ключи `ORDER BY` базовых сателлитов на `ReplacingMergeTree(load_dt)` входит `load_dt`. Поэтому строки с разным временем загрузки сохраняются как разные версии, а `FINAL` сам по себе не выбирает одну актуальную строку на сущность. Новые таблицы эпизодов и утверждений используют `MergeTree`. Выбор версии задается запросом отдельно. `load_dt` фиксирует время загрузки и сам по себе не определяет время действия состояния в предметной области.

В базовом DDL периоды `valid_from`/`valid_to` предусмотрены для `S_PERSON_PLATFORM_ACCOUNT_EFFECTIVITY`, но не для связей объектов с проектами. В дополнении временная семантика четырех отношений представлена отдельными эпизодами; `NULL` обозначает неограниченную границу, а не неизвестную дату. Одного DDL недостаточно для исполнения правил. Для прежних записей нельзя автоматически восстановить идентичность эпизода, периоды или основания утверждений, если эти сведения отсутствуют. Миграция исходных строк и полный производственный ETL в дополнительные материалы не входят.

## Карта основных объектов

| Тип | Таблица | С чем связана |
|---|---|---|
| Hub | `H_PERSON` | аккаунты, проекты, события, профиль |
| Hub | `H_PROJECT` | участники, репозитории, темы, карточки, события |
| Hub | `H_PLATFORM` | описание цифрового источника |
| Hub | `H_PLATFORM_ACCOUNT` | участник, события, свойства аккаунта |
| Hub | `H_REPOSITORY` | проект, события GitLab, свойства репозитория |
| Hub | `H_STREAM_TOPIC` | проект, события Zulip, свойства темы |
| Hub | `H_TASK_CARD` | проект, события Wekan/Taiga, свойства карточки |
| Hub | `H_ACTIVITY_EVENT` | автор, проект, объект источника, детали события |
| Link | `L_PERSON_PLATFORM_ACCOUNT` | участник ↔ учетная запись |
| Link | `L_PERSON_PROJECT` | участник ↔ проект |
| Link | `L_PROJECT_REPOSITORY` | проект ↔ репозиторий |
| Link | `L_PROJECT_STREAM_TOPIC` | проект ↔ канал/тема |
| Link | `L_PROJECT_TASK_CARD` | проект ↔ карточка |
| Link | `L_ACTIVITY_ACCOUNT` | исходное событие ↔ учетная запись |
| Link | `L_ACTIVITY_ACTOR` | зарегистрированное утверждение: событие ↔ участник ↔ учетная запись |
| Link | `L_ACTIVITY_PROJECT` | зарегистрированное утверждение: событие ↔ проект |
| Link | `L_ACTIVITY_REPOSITORY` | событие ↔ репозиторий |
| Link | `L_ACTIVITY_STREAM_TOPIC` | событие ↔ канал/тема |
| Link | `L_ACTIVITY_TASK_CARD` | событие ↔ карточка |
| Satellite | `S_*` | свойства и история |

## Что вынесено из ключевых структур

Изменяемые поля не хранятся в Hubs и Links. История роли в проекте и история сопоставления учетной записи находятся в сателлитах связей. Поля, характерные только для одной платформы, также вынесены в отдельные сателлиты событий.
