# План разработки 3: live-лог и телеметрия приложения через Redpanda

Статус: решения согласованы, этап 1 реализован (2026-12-15).

Документ уточняет практическую реализацию этапов 2–3 из `plan/02_DevPlan2.md` с учётом обсуждения:
как встроить Kafka в текущее приложение, не ломая пайплайн и существующий веб-интерфейс.

Область: приложение `src/`, веб-слой `web/`, инфраструктура Redpanda (`init-auth.sh`, `docker-compose.yml`),
конфиги и unit-тесты. Парсеры, SQLite-модели и бизнес-логика сбора данных по смыслу не меняются.

---

## 1. Принятые решения

- **БД остаётся источником бизнес-данных.** Kafka — поток телеметрии/activity для live-лога и мониторинга,
  а не замена БД и не шина бизнес-данных. Дублировать содержимое БД в Kafka не нужно.
- **Один продюсер и один консьюмер.** Не два консьюмера: один `PublisherService` и один фоновый
  `ConsumerService`. Общий слой `src/clients/kafka.py` отвечает за конфиг, SASL и статус доступности.
- **Структура сервисов без нового каталога.** Телеметрия живёт в `src/services/` тремя файлами:
  `events_service.py`, `publisher_service.py`, `consumer_service.py` — в одном стиле с
  `parser_service.py` и `researcher_service.py`. Отдельного пакета `src/telemetry/` не создаём.
- **Не таймер в утилсах и не опрос файлов.** Консьюмер — фоновый поток (внутри `ConsumerService`)
  с циклом `poll(timeout)`. Он запускается в `lifespan` FastAPI, а не через `setInterval`/утилиту
  раз в N секунд.
- **Флаг доступности с восстановлением.** При старте проверяем брокер коротким таймаутом; если он недоступен,
  приложение работает дальше. Флаг не «залипает» навсегда: публикация и health-check периодически пробуют
  восстановить соединение с backoff. Ошибка брокера не должна ломать сбор данных.
- **Публикация встроена в пайплайн через `RunLogger`/`PublisherService`.** Не один дополнительный шаг только
  в `SiteResearcher`: события нужны на старте/финише прогона, этапах, играх, комментариях, анализе,
  летсплеях и ошибках. Точки публикации расставляются по этапам процесса в
  `src/processors/site_researcher.py` и в `src/services/researcher_service.py` (включая циклы игр,
  комментариев, анализа и летсплеев). Реализуем **полный типизированный каталог** из `02_DevPlan2.md`,
  а не только общий activity-лог.
- **Live-лог в вебе идёт через отдельный SSE `/api/activity/stream`.** `ConsumerService` складывает
  события в кольцевой буфер, `EventBroadcaster` раздаёт их в браузер. `activity.log` и флаг
  `activity_to_file` выводятся из использования и помечаются deprecated: файл больше не пишется,
  отдельного debug-fallback нет. `access.log` и `error.log` остаются техническими логами.
  Если брокер выключен или недоступен, вместо содержимого activity-лога в вебе показывается плашка
  «Брокер выключен — телеметрия недоступна» / «Брокер недоступен — телеметрия недоступна».
- **Авторизация — существующие общие креды.** Отдельного telemetry-пользователя не заводим: приложение
  использует те же `REDPANDA_ADMIN_*`, что и тесты/локальная работа (админ имеет доступ к `telemetry.*`
  и группе `metacritic-live-log`). Пароли остаются только в `.env`; новые ACL/пользователи в
  `init-auth.sh` и `docker-compose.yml` не добавляются.
- **Интеграционные тесты не трогаем.** Существующий `tests/integration/kafka/` и его 36 тестов
  остаются как есть; эта задача покрывается unit-тестами и ручной проверкой приложения с Redpanda.
- **Авторизация обязательна для продюсера и консьюмера.** Используем SASL/SCRAM-SHA-256 и существующие
  общие креды `REDPANDA_ADMIN_*`; пароли только в `.env`, в `config.yaml` — имена переменных.
- **Приложение не падает из-за брокера.** Если брокер недоступен: live-лог не работает, ошибки публикации
  пишутся в `error.log`, в вебе показывается сообщение вида «телеметрия отключена: брокер недоступен».
  После поднятия брокера live-лог восстанавливается без перезапуска приложения.

---

## 2. Архитектура

```text
SiteResearcher / ResearcherService
        │  rl.activity(...) / rl.info(...) / rl.error(...)
        │  + типизированные emit(...) на этапах
        ▼
RunLogger ──► PublisherService ──► KafkaClient ──► Redpanda (telemetry.*)
        │                                              │
        └──► access.log / error.log                    │ group metacritic-live-log
           (activity.log только в debug-режиме)         ▼
                                              ConsumerService (фоновый поток)
                                                        │ dedup LRU, ring buffer
                                                        ▼
                                              web/app.py: EventBroadcaster
                                                        │ SSE /api/activity/stream
                                                        ▼
                                                браузер (вкладка activity)
```

`PublisherService` и `ConsumerService` используют общие `EventsService` и `KafkaClient`/`KafkaStatus`,
чтобы формат событий, роутинг по топикам и статус доступности были едиными.

Статус Kafka:

```text
KafkaClient / KafkaStatus
  enabled       — broker.enabled из конфига
  available     — удалось ли последнее подключение/публикация
  last_error    — последняя ошибка (для лога и UI)
  last_check_at — время последней проверки
```

Если `broker.enabled=false` — Kafka-клиент не создаёт подключение, `activity.log` остаётся рабочим
(или включается debug-флагом), в вебе показывается, что телеметрия отключена.

---

## 3. Компоненты и поведение

### 3.1. `src/clients/kafka.py` — транспорт и конфиг

- Загрузка секции `broker` из конфига и SASL-кредов из env (`username_env` / `password_env`).
- `KafkaConfig`: bootstrap servers, client_id, group, mechanism, topics, timeouts, retry interval.
- `KafkaStatus`: потокобезопасный флаг `available`, `last_error`, `last_check_at`.
- `KafkaClient`:
  - проверка подключения `check()` с коротким таймаутом;
  - создание `Producer`/`Consumer` с `SASL_PLAINTEXT` + `SCRAM-SHA-256`;
  - периодическая попытка переподключения при недоступности (backoff, не блокирует pipeline);
  - фабрики конфигов для продюсера и консьюмера.
- Логирование ошибок подключения — в `error.log`, без секретов.
- Пароли не хранятся в `config.yaml`, не попадают в события и не печатаются в логах.

### 3.2. `src/services/events_service.py` — конверт и каталог

- `EventsService` / `EventEnvelope` по контракту `02_DevPlan2.md`:
  `schema_version=1`, `event_id` (UUID4), `occurred_at` UTC ISO, `producer="metacritic-research"`,
  `run_id`, опциональный `research_id`, `event_type`, `stage`, `level`, `status`, `message`,
  `entity`, `metrics`, `error`, `data`.
- Сериализация в JSON UTF-8, парсинг для консьюмера, защита от невалидного JSON.
- Константы типов событий и маппинг `event_type` → топик:
  `telemetry.runs`, `telemetry.game_cards`, `telemetry.comments`,
  `telemetry.analyses`, `telemetry.letsplays`, `telemetry.errors`.
- Хелперы сборки событий для процессора/сервисов, чтобы не собирать словари вручную по коду.
- Каталог событий — полный, по разделу 3.7 и `02_DevPlan2.md`; реализуем все типы сразу.

### 3.3. `src/services/publisher_service.py` — публикация

- `PublisherService` принимает `KafkaClient`, `EventsService` и callback ошибок/логгер.
- Методы:
  - `publish(event)` — выбрать топик по типу, ключ по правилам (`run_id`/сущность), отправить без
    блокировки пайплайна; ошибки delivery report → `error.log`; при неуспехе обновить `KafkaStatus`.
  - `emit(event_type, stage, message, ...)` — собрать конверт через `EventsService` и опубликовать.
  - типизированные методы/хелперы для этапов (`run_started`, `stage_finished`, `game_updated` и т.п.)
    по мере внедрения каталога событий.
- Если `broker.enabled=false` или `available=false`, публикация пропускается без исключения.
- При ошибке брокера пайплайн продолжает работу; попытка переподключения — по таймеру/backoff.
- `flush()`/`close()` для корректного завершения.

### 3.4. `src/utils/logger.py` — `RunLogger`

- Сохраняем публичные сигнатуры `info()`, `error()`, `activity()`.
- Добавляем опциональные зависимости: `PublisherService`, `run_id`/`set_run_id`, `emit_event(...)`.
- `info()` и `error()` по-прежнему пишут `access.log`/`error.log`.
- `error()` дополнительно публикует событие `error` в `telemetry.errors` (если брокер включён);
  ошибка публикации пишется в `error.log` и не всплывает в пайплайн.
- `activity()` оставляем как deprecated-совместимость: файл `activity.log` больше не пишется;
  новые вызовы заменяются типизированными `emit_event(...)` в `SiteResearcher`/`ResearcherService`.
  Если `activity()` всё же вызван — можно опубликовать событие `stage.progress` с
  `stage="system"`/`message` в Kafka, без записи файла.
- Валидация: `activity_to_file`/`activity_file` больше не используются для записи;
  если брокер выключен, activity-события просто не публикуются, а веб показывает плашку отключения.

### 3.5. `src/services/consumer_service.py` — live-лог

- `ConsumerService` (внутри — фоновый поток `KafkaLogConsumer`):
  - фоновый поток, запускается из `web/app.py` в `lifespan`;
  - consumer group `metacritic-live-log`, подписка на все `telemetry.*` топики;
  - `poll(timeout)` в цикле, разбор JSON через `EventsService`, пропуск невалидных событий
    с записью в `error.log`;
  - дедупликация по `event_id` через `DedupCache` (LRU, 10 000);
  - кольцевой буфер последних 200–500 событий;
  - callback `on_event(event)` → `EventBroadcaster` → SSE;
  - аккуратный `stop()` с закрытием consumer и join потока;
  - при недоступном брокере не роняет приложение, обновляет статус и пытается переподключиться.
- Если `broker.enabled=false`, консьюмер не запускается.

### 3.6. Точки публикации в пайплайне

Публикация не должна быть одним шагом «в конце»: события привязаны к реальным этапам процесса.

`src/processors/site_researcher.py`:

- старт/успешное завершение/ошибка каждого из процессов `research_new_game`, `research_upd_game`,
  `research_letsplay` — события уровня `run.*`;
- границы этапов: сбор листинга/игр, обогащение карточек, сбор комментариев, анализ, поиск летсплеев,
  суммирование летсплеев — события `stage.*` с длительностью и счётчиками;
- прокидывание `run_id`, `research_id` и ссылки на `PublisherService`/логгер в сервисы;
- закрытие/`flush` при завершении процесса и в `finally`.

`src/services/researcher_service.py`:

- точечные доменные события в существующих циклах, без изменения бизнес-логики:
  - найденные/добавленные/обновлённые игры и ошибки обогащения (`game.*`);
  - старт/результаты/ошибки сбора комментариев по игре/типу/платформе (`comments.*`);
  - батчи анализа и итоги (`analysis.*`);
  - поиск/проверка/суммирование летсплеев и ошибки (`letsplay.*`).
- Основные бизнес-логика и возвращаемые значения сервисов при этом не меняются; публикация идёт только
  при включённом/доступном брокере и не влияет на результат при ошибке публикации.

### 3.7. Полный каталог событий и точки публикации

Каталог соответствует `02_DevPlan2.md`. Публикуем только при `broker.enabled=true` (и доступном брокере);
при ошибке публикации пайплайн продолжает работу.

**`telemetry.runs`** (ключ `run_id`):

- `run.started` — старт `research_new_game` / `research_upd_game` / `research_letsplay`;
  `data.kind`, `data.trigger`;
- `run.finished` — успешное завершение процесса; `metrics.duration_ms` и счётчики этапа;
- `run.failed` — исключение процесса; `status=failed`, `error`;
- `stage.started` / `stage.finished` — границы этапов `collect`, `enrich`, `comments`, `analyze`,
  `letsplay`; `stage`, `metrics.duration_ms`, счётчики;
- `stage.progress` — прогресс обхода/страниц, `data.page`, `metrics.found_in_window`/`total`;
- control-plane из веба: `run.requested`, `run.reset`, `run.skipped`, `run.scheduled`.

**`telemetry.game_cards`** (ключ `game_slug`):

- `game.discovered` — игра найдена в карусели/листинге; `entity`, `data.source`;
- `game.added` — новая игра обогащена и добавлена; `entity`, `data.platforms`, скоры, видео,
  `metrics.duration_ms`;
- `game.updated` — существующая игра обновлена в `research_upd_game`; `entity`, `data.platforms`;
- `game.failed` — ошибка обогащения/обновления; `status=failed`, `error`, `data.slug`.

**`telemetry.comments`** (ключ `game_slug`):

- `comments.collection_started` — старт сбора по игре/типу/платформе; `entity`, `data`;
- `comments.collected` — платформа собрана; `metrics.total`, `metrics.new`;
- `comments.collection_failed` — ошибка Playwright/парсера; `status=failed`, `error`;
- `comments.collection_finished` — итог по игре/типу; `metrics.platforms`, `total`, `new`, `errors`,
  `duration_ms`.

**`telemetry.analyses`** (ключ `game_slug`):

- `analysis.started` — старт батча LLM-анализа; `entity`, `data.platform`, `metrics.comments_count`;
- `analysis.finished` — батч обработан; `status=success|empty|failed`, `entity`, `data.platform`,
  `metrics.comments_count`, `summary_len`, `duration_ms`, `error`;
- `analysis.run_finished` — итог анализа прогона; `metrics.batches`, `empty`, `errors`, `duration_ms`.

**`telemetry.letsplays`** (ключ `game_slug`):

- `letsplay.search_finished` — результат поиска/проверки ролика; `status`, `entity`,
  `data.video_url/title/channel/views/upload_date`, `error`;
- `letsplay.summary_finished` — резюме субтитров готово/упало; `status`, `entity`,
  `data.video_url`, `metrics.summary_len`, `error`.

**`telemetry.errors`** (ключ `run_id`/`game_slug`):

- `error` — техническая ошибка/ретрай; `stage`, `error.type/message/retryable`, `data.context`;
- `consumer.error` — консьюмер не смог разобрать событие; `data.topic/partition/offset`, `error`;
- `platform.not_found` — платформа отсутствует в справочнике; `status=failed`,
  `data.game_slug/review_type/platform`.

Точки публикации по коду:

- `src/processors/site_researcher.py` — `run.*`, `stage.*`, открытие/закрытие run_id,
  `game.discovered` после сбора, `analysis.run_finished`;
- `src/services/researcher_service.py` — `game.added/game.updated/game.failed` в
  `enrich_game_cards`/`fill_game_params`; `comments.*` в `collect_comments`; `analysis.started/finished`
  в `analyze_comments`; `letsplay.search_finished` в `find_letsplays`; `letsplay.summary_finished`
  в `summarize_letsplays`; `platform.not_found` в `collect_comments`;
- `src/utils/logger.py` — `error` в `telemetry.errors` из `RunLogger.error`;
- `web/app.py` — control-plane `run.requested/run.reset/run.skipped/run.scheduled` из API/шедулера.

### 3.8. `web/app.py`, шаблоны и JS

- В `lifespan`:
  - создать `KafkaClient`/статус;
  - если `broker.enabled` — создать/запустить `ConsumerService` и подключить его к broadcaster;
  - при shutdown — остановить консьюмер и закрыть клиентов.
- Добавить SSE-поток live-лога `/api/activity/stream` (или расширить существующий `/api/events`
  типом события; предпочтительно отдельный endpoint, чтобы не ломать текущий SSE статуса запуска).
  При подключении отправлять буфер последних событий, затем live-события.
- `/api/activity` оставить:
  - при Kafka-режиме возвращать буфер/статус (`source: "kafka"`, `available`, `message`);
  - при файловом режиме читать `activity.log` как раньше;
  - при недоступном брокере возвращать статус и сообщение для UI.
- В `web/templates/settings.html`: вкладка activity больше не называется `activity.log`; добавить
  контейнер/баннер состояния телеметрии:
  «Live-лог через Kafka» / «Брокер выключен — телеметрия недоступна» /
  «Брокер недоступен — телеметрия недоступна».
- В `web/static/js/app.js`:
  - для вкладки activity использовать `EventSource('/api/activity/stream')` при доступном брокере;
  - при выключенном/недоступном брокере вместо содержимого лога показывать плашку-статус;
  - если брокер поднялся позже — периодически обновлять статус и открывать SSE без перезагрузки;
  - не ломать вкладки access/error и остальной интерфейс;
  - при завершении процесса обновлять буфер.

### 3.9. Авторизация и ACL

Используем существующие общие креды `admin` для тестов и приложения — новых пользователей и ACL не
заводим:

- env: `REDPANDA_ADMIN_USER`, `REDPANDA_ADMIN_PASSWORD` (только `.env`);
- SASL/SCRAM-SHA-256, `SASL_PLAINTEXT` на localhost;
- `config.example.yaml` в `broker.security.username_env/password_env` ссылается на эти env-имена;
- `infra/broker/init-auth.sh`, `docker-compose.yml`, `.env.example` не меняются;
- админ имеет доступ к `telemetry.*` и consumer group `metacritic-live-log`.

---

## 4. Структура проекта: факт и целевые изменения

### 4.1. Текущая структура (факт)

```text
game_aggregator/
├── main.py
├── setup_db.py
├── docker-compose.yml
├── config.example.yaml
├── config.yaml                         # локальный, ignored
├── .env.example
├── .env                                # локальный, ignored
├── .gitignore
├── pytest.ini
├── requirements.txt
├── README.md
├── prompts/
│   ├── analyze_batch.txt
│   ├── letsplay_pick.txt
│   ├── letsplay_search.txt
│   └── letsplay_summary.txt
├── infra/
│   └── brocker/
│       ├── Dockerfile
│       ├── README.md
│       ├── init-auth.sh
│       └── init-topics.sh
├── src/
│   ├── __init__.py
│   ├── db.py
│   ├── models.py
│   ├── clients/
│   │   ├── __init__.py
│   │   ├── llm_client.py
│   │   ├── metacritic.py
│   │   ├── playwright_client.py
│   │   └── ytdlp.py
│   ├── processors/
│   │   ├── __init__.py
│   │   └── site_researcher.py
│   ├── services/
│   │   ├── __init__.py
│   │   ├── parser_service.py
│   │   └── researcher_service.py
│   └── utils/
│       ├── __init__.py
│       ├── logger.py
│       └── scheduler.py
├── web/
│   ├── app.py
│   ├── static/
│   │   ├── css/style.css
│   │   ├── favicon.svg
│   │   └── js/app.js
│   └── templates/
│       ├── base.html
│       ├── game_card.html
│       ├── games_list.html
│       └── settings.html
├── plan/
│   ├── 01_DevPlan.md
│   ├── 02_DevPlan2.md
│   ├── 05_DevPlan3.md
│   ├── 03_kafka_test.md
│   └── 04_kafka_test_request.md
└── tests/
    ├── __init__.py
    ├── unit/
    │   ├── agent/
    │   │   ├── conftest.py
    │   │   ├── fixtures/*.html
    │   │   ├── test_criteria.py
    │   │   ├── test_db.py
    │   │   ├── test_llm_client.py
    │   │   ├── test_metacritic.py
    │   │   ├── test_parser_service.py
    │   │   ├── test_researcher_service.py
    │   │   ├── test_scheduler.py
    │   │   └── test_web_templates.py
    │   └── kafka/
    │       ├── test_connection_config.py
    │       ├── test_dedup_cache.py
    │       └── test_event_factory.py
    └── integration/
        ├── __init__.py
        ├── conftest.py
        └── kafka/
            ├── __init__.py
            ├── conftest.py
            ├── clients/...
            ├── data/...
            ├── steps/...
            ├── test_auth_acl.py
            ├── test_consume.py
            ├── test_offsets_lag.py
            └── test_publish.py
```

### 4.2. Целевая структура (что добавляем и меняем)

```text
game_aggregator/
├── main.py
├── setup_db.py
├── docker-compose.yml                  # без изменений
├── config.example.yaml                 # [CHANGE] broker-секция: REDPANDA_ADMIN_* env, таймауты, activity deprecated
├── config.yaml                         # локальный, ignored; при включении добавить broker
├── .env.example                        # без изменений (REDPANDA_ADMIN_* уже есть)
├── .env                                # локальный, ignored; секреты только здесь
├── .gitignore
├── pytest.ini
├── requirements.txt                    # без новых зависимостей (confluent-kafka уже есть)
├── README.md                           # [CHANGE] запуск, auth, live-лог, плашка отключения
├── prompts/                            # без изменений
├── infra/
│   └── brocker/
│       ├── Dockerfile
│       ├── README.md                   # без изменений
│       ├── init-auth.sh                # без изменений
│       └── init-topics.sh
├── src/
│   ├── __init__.py
│   ├── db.py                           # без изменений
│   ├── models.py                       # без изменений
│   ├── clients/
│   │   ├── __init__.py
│   │   ├── llm_client.py
│   │   ├── metacritic.py
│   │   ├── playwright_client.py
│   │   ├── ytdlp.py
│   │   └── kafka.py                    # [NEW] KafkaConfig, KafkaStatus, KafkaClient, SASL/health
│   ├── processors/
│   │   ├── __init__.py
│   │   └── site_researcher.py          # [CHANGE] Kafka/publisher, run_id, события этапов процесса
│   ├── services/
│   │   ├── __init__.py
│   │   ├── parser_service.py
│   │   ├── events_service.py           # [NEW] EventsService: конверт, типы, роутинг, сериализация
│   │   ├── publisher_service.py        # [NEW] PublisherService: публикация, retry/backoff
│   │   ├── consumer_service.py         # [NEW] ConsumerService: фоновый консьюмер, DedupCache, буфер
│   │   └── researcher_service.py       # [CHANGE] точечные события в циклах игр/комментов/анализа/летсплеев
│   └── utils/
│       ├── __init__.py
│       ├── logger.py                   # [CHANGE] publisher, run_id, emit, error-события
│       └── scheduler.py
├── web/
│   ├── app.py                          # [CHANGE] lifespan consumer, /api/activity/stream, статус
│   ├── static/
│   │   ├── css/style.css               # [CHANGE] стиль статуса телеметрии (при необходимости)
│   │   ├── favicon.svg
│   │   └── js/app.js                   # [CHANGE] SSE activity + fallback + статус
│   └── templates/
│       ├── base.html
│       ├── game_card.html
│       ├── games_list.html
│       └── settings.html               # [CHANGE] баннер/индикатор статуса телеметрии
├── plan/
│   ├── 01_DevPlan.md
│   ├── 02_DevPlan2.md
│   ├── 05_DevPlan3.md                     # [NEW] этот документ
│   ├── 03_kafka_test.md
│   └── 04_kafka_test_request.md
└── tests/
    ├── __init__.py
    ├── unit/
    │   ├── agent/
    │   │   ├── conftest.py
    │   │   ├── fixtures/*.html
    │   │   ├── test_criteria.py
    │   │   ├── test_db.py
    │   │   ├── test_llm_client.py
    │   │   ├── test_metacritic.py
    │   │   ├── test_parser_service.py
    │   │   ├── test_researcher_service.py
    │   │   ├── test_scheduler.py
    │   │   ├── test_web_templates.py       # [CHANGE] проверки нового статуса/разметки
    │   │   ├── test_kafka_client.py        # [NEW] конфиг, SASL, disabled/available
    │   │   ├── test_events_service.py      # [NEW] конверт, типы, сериализация
    │   │   ├── test_publisher_service.py   # [NEW] disabled/error/роутинг с fake producer
    │   │   └── test_consumer_service.py    # [NEW] dedup LRU, буфер, fake poll
    │   └── kafka/
    │       ├── test_connection_config.py
    │       ├── test_dedup_cache.py
    │       └── test_event_factory.py
    └── integration/                        # НЕ ТРОГАЕМ в этой задаче
        ├── __init__.py
        ├── conftest.py
        └── kafka/                          # существующие 36 интеграционных тестов без изменений
            ├── __init__.py
            ├── conftest.py
            ├── clients/...
            ├── data/...
            ├── steps/...
            ├── test_auth_acl.py
            ├── test_consume.py
            ├── test_offsets_lag.py
            └── test_publish.py
```

Файлы, которые не должны меняться в рамках этой задачи:

- `src/db.py`, `src/models.py`, `src/services/parser_service.py`;
- бизнес-логика парсеров/LLM/YouTube в существующих клиентах;
- **все интеграционные тесты**, в первую очередь `tests/integration/kafka/` и его 36 тестов — не
  переписываем, не дополняем и не трогаем; они остаются зоной ответственности инициативы пользователя.

---

## 5. Этапы реализации

### Этап 1. Инфраструктура и полный каталог событий

Цель: получить полный путь `RunLogger/SiteResearcher/ResearcherService → PublisherService → Kafka →
ConsumerService → SSE → браузер` и корректное поведение при недоступном брокере.

Входит:

- `src/clients/kafka.py`: конфиг из `broker`, SASL/SCRAM на `REDPANDA_ADMIN_*`, health-check,
  статус доступности, backoff/retry;
- `src/services/events_service.py`: `EventEnvelope`, полный каталог типов, роутинг по топикам,
  сериализация/парсинг, хелперы событий;
- `src/services/publisher_service.py`: безопасная публикация, ключи партиционирования, delivery errors,
  retry/backoff, `flush/close`;
- `src/utils/logger.py`: `run_id`, `emit_event`, публикация `error` в `telemetry.errors`, сохранение
  `access.log`/`error.log`; `activity.log` deprecated и не пишется;
- `src/processors/site_researcher.py`: создание Kafka-клиента/паблишера, `run_id`, `run.*`/`stage.*`,
  точки публикации по процессам сбора, обновления и летсплеев;
- `src/services/researcher_service.py`: точечные доменные события в циклах игр, комментариев,
  анализа и летсплеев без изменения бизнес-логики и возвращаемых значений;
- `src/services/consumer_service.py`: фоновый консьюмер, `DedupCache` LRU, буфер, callback,
  `consumer.error`, восстановление после недоступности;
- `web/app.py`: запуск/остановка консьюмера в `lifespan`, отдельный SSE `/api/activity/stream`,
  статус в `/api/activity`, control-plane события `run.requested`/`run.reset`/`run.skipped`/`run.scheduled`;
- `web/templates/settings.html`, `web/static/js/app.js`: SSE activity, плашка
  «Брокер выключен — телеметрия недоступна» / «Брокер недоступен — телеметрия недоступна»,
  восстановление live-лога;
- `config.example.yaml`, `README.md`: env-имена `REDPANDA_ADMIN_*`, deprecated `activity_to_file`;
- unit-тесты с fake producer/consumer без реального брокера;
- ручная проверка с Redpanda: брокер поднят → события идут в UI; брокер остановлен → пайплайн работает,
  UI показывает плашку; после поднятия брокера live-лог возвращается.

Интеграционные тесты на этом этапе не изменяются.

Критерии готовности:

- при `broker.enabled=false` поведение приложения работает без Kafka, в вебе видна плашка отключения;
- при `broker.enabled=true` и доступном брокере полный типизированный поток событий приходит в UI через SSE;
- при недоступном брокере ошибка не всплывает в пайплайн, пишется в `error.log`;
- `activity.log` больше не создаётся и не пополняется;
- продюсер и консьюмер используют SASL/SCRAM с общими `REDPANDA_ADMIN_*`;
- unit-тесты приложения не требуют Redpanda; существующие интеграционные Kafka-тесты остаются зелёными
  и не изменяются.

### Этап 2. Стабилизация и контроль

Цель: проверить полный каталог на реальном пайплайне, убедиться в отсутствии секретов в событиях,
добавить недостающие контрольные события и тесты на ошибки consumer/JSON.

Входит:

- проверка `telemetry.runs/game_cards/comments/analyses/letsplays/errors` на реальном прогоне;
- unit-тесты на все ветки ошибок и формат событий;
- проверка восстановления после остановки/запуска Redpanda;
- обновление README при необходимости.

Интеграционные тесты не изменяются.

---

## 6. Тестирование и проверка

- Unit-тесты без брокера:
  - `test_kafka_client.py`: конфиг, SASL, disabled/available;
  - `test_events_service.py`: mock поля, UUID, сериализация/парсинг, отсутствие секретов;
  - `test_publisher_service.py`: `enabled=false`, `available=false`, ошибки delivery, роутинг по типам;
  - `test_consumer_service.py`: дедуп LRU, буфер, невалидный JSON, остановка потока;
  - `test_web_templates.py`: статус activity и разметка настроек (с fake broadcaster/клиентом).
- Ручная проверка приложения с Redpanda:
  - Redpanda запущена, `telemetry.*` топики доступны общим `REDPANDA_ADMIN_*`;
  - публикация из пайплайна видна в consumer и UI;
  - остановить Redpanda → пайплайн завершает работу, UI показывает плашку отключения;
  - поднять Redpanda → consumer/статус восстанавливаются;
  - проверить отсутствие утечек паролей в `access.log`/`error.log` и событиях;
  - проверить, что `activity.log` не создаётся.
- **Интеграционные тесты `tests/integration/` не изменяются и не дополняются.** Существующие 36
  Kafka integration-тестов должны остаться зелёными; их правки — вне этой задачи.

---

## 7. Зафиксированные решения

1. Используем старые общие креды `REDPANDA_ADMIN_*` для тестов и приложения; новых пользователей/ACL нет.
2. Каталог событий — полный, по `02_DevPlan2.md`; MVP только с activity-событиями не делаем.
3. `activity.log`/`activity_to_file` deprecated и не используется: файл не пишется, вместо лога при
   выключенном/недоступном брокере в вебе плашка отключения.
4. SSE live-лога — отдельный `/api/activity/stream`.
5. Точечное изменение `src/services/researcher_service.py` разрешено: при включённом брокере публикуем
   соответствующие доменные события в циклах игр/комментов/анализа/летсплеев.
6. Интеграционные тесты `tests/integration/` не трогаем.
