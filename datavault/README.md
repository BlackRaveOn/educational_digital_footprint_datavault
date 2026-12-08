# Data Vault 2.0

Ниже описана базовая схема `ddl.sql`. Аддитивное дополнение находится в `model_extensions.sql`, а уточненная семантика исходной связи события с аккаунтом, эпизодов и прямых утверждений — в [MODEL_CONTRACT.md](MODEL_CONTRACT.md).

`datavault/ddl.sql` описывает исторический слой.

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

`H_PERSON` соответствует участнику, а `H_PLATFORM_ACCOUNT` — его учетной записи в конкретном сервисе. Между ними находится `L_PERSON_PLATFORM_ACCOUNT`. Для меняющегося сопоставления в `S_PERSON_PLATFORM_ACCOUNT_EFFECTIVITY` предусмотрены поля `valid_from` и `valid_to`; их заполнение и согласованность должен обеспечивать ETL.

Для участия в проекте используется `L_PERSON_PROJECT`. Роль, статус и даты участия не входят в Link и записываются в `S_PERSON_PROJECT_MEMBERSHIP`.

Репозиторий, канал/тема Zulip и карточка задачи связаны с учебным проектом через `L_PROJECT_REPOSITORY`, `L_PROJECT_STREAM_TOPIC` и `L_PROJECT_TASK_CARD`.

### Ключи объектов платформ

Идентификаторы репозитория, темы, карточки или аккаунта уникальны только внутри своего источника. Поэтому в `H_PLATFORM_ACCOUNT`, `H_REPOSITORY`, `H_STREAM_TOPIC`, `H_TASK_CARD` и `H_ACTIVITY_EVENT` ключ объекта строится с учетом `platform_hk`.

В данном DDL `platform_hk` — часть пространства бизнес-ключа, а не изменяемый атрибут. Отдельный Link с платформой нужен только тогда, когда само отношение с платформой становится самостоятельным объектом истории.

## 2. Событие и его контекст

```mermaid
flowchart LR
    HAE[H_ACTIVITY_EVENT]

    LAA[L_ACTIVITY_ACTOR]
    LAP[L_ACTIVITY_PROJECT]
    LAR[L_ACTIVITY_REPOSITORY]
    LAST[L_ACTIVITY_STREAM_TOPIC]
    LATC[L_ACTIVITY_TASK_CARD]

    HP[H_PERSON]
    HPA[H_PLATFORM_ACCOUNT]
    HPR[H_PROJECT]
    HR[H_REPOSITORY]
    HST[H_STREAM_TOPIC]
    HTC[H_TASK_CARD]

    HAE --> LAA
    HP --> LAA
    HPA --> LAA

    HAE --> LAP
    HPR --> LAP

    HAE --> LAR
    HR --> LAR

    HAE --> LAST
    HST --> LAST

    HAE --> LATC
    HTC --> LATC
```

`H_ACTIVITY_EVENT` хранит ключ атомарного действия. Автор и использованная учетная запись присоединяются через `L_ACTIVITY_ACTOR`, проект — через `L_ACTIVITY_PROJECT`. Репозиторий, тема или карточка задачи добавляются через соответствующий `L_ACTIVITY_*`.

За счет этого общая часть события не зависит от набора полей GitLab, Zulip или Wekan.

## 3. Сателлиты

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

В ключи `ORDER BY` сателлитов входит `load_dt`. Поэтому строки с разным временем загрузки сохраняются как разные версии, а `ReplacingMergeTree(load_dt)` и `FINAL` сами по себе не выбирают одну актуальную строку на сущность. Такой выбор задаётся запросом отдельно. `load_dt` фиксирует время загрузки и сам по себе не определяет время действия состояния в предметной области.

Периоды `valid_from`/`valid_to` предусмотрены для `S_PERSON_PLATFORM_ACCOUNT_EFFECTIVITY`. У `L_PROJECT_REPOSITORY`, `L_PROJECT_STREAM_TOPIC` и `L_PROJECT_TASK_CARD` периодов действия в данном DDL нет: сохранённых связей и `load_dt` недостаточно, чтобы однозначно восстановить действующую связь после её переназначения. Для исторического среза необходимо согласовать дополнительные правила временной атрибуции и чтения; наличие событийных `L_ACTIVITY_*` помогает только при корректной фиксации контекста события загрузкой.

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
| Link | `L_ACTIVITY_ACTOR` | событие ↔ участник ↔ учетная запись |
| Link | `L_ACTIVITY_PROJECT` | событие ↔ проект |
| Link | `L_ACTIVITY_REPOSITORY` | событие ↔ репозиторий |
| Link | `L_ACTIVITY_STREAM_TOPIC` | событие ↔ канал/тема |
| Link | `L_ACTIVITY_TASK_CARD` | событие ↔ карточка |
| Satellite | `S_*` | свойства и история |

## Что вынесено из ключевых структур

Изменяемые поля не хранятся в Hubs и Links. История роли в проекте и история сопоставления учетной записи находятся в сателлитах связей. Поля, характерные только для одной платформы, также вынесены в отдельные сателлиты событий.
