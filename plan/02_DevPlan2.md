# План разработки 2: телеметрическая шина Redpanda

Статус: черновик на согласование. Код не меняется до утверждения плана.

Область: только телеметрия. Пайплайн, парсеры, `ResearcherService`, `SiteResearcher`, SQLite и бизнес-данные
(`games`, `game_param`, `comments`, `analyses`, `letsplays`) остаются как есть. Redpanda — журнал телеметрии,
а не замена БД и не шина бизнес-данных.

Демо-режим: один узел Redpanda, 2 партиции на топик, replication factor 1, короткий retention.

---

## 1. Архитектура (общая для всех этапов)

### 1.1. Компоненты

```
SiteResearcher / ResearcherService / clients
        │  rl.activity(...) / rl.error(...) / rl.info(...)
        ▼
RunLogger ──► EventPublisher ──► Redpanda (telemetry.*)
        │                              │
        └──► error.log / access.log    │ consumer group metacritic-live-log
           (технические логи остаются) │
                                       ▼
                              web/app.py: EventBroadcaster
                                       │ SSE
                                       ▼
                                  браузер (вкладка activity)
```

`activity.log` в этапе 2 отключается: activity-события идут прямо в Kafka, веб-консьюмер читает топики и
раздаёт их в браузер через SSE. Промежуточного файла activity нет. `access.log` и `error.log` остаются
техническими логами (диагностика, ретраи, полные стектрейсы).

### 1.2. Топики

| Топик | Назначение | Ключ | Партиции | RF | Retention |
|---|---|---|---|---|---|
| `telemetry.runs` | жизненный цикл прогонов и этапов | `run_id` | 2 | 1 | 2 дня |
| `telemetry.game_cards` | обнаружение и обогащение карточек игр | `game_slug` | 2 | 1 | 2 дня |
| `telemetry.comments` | сбор отзывов (без LLM-анализа) | `game_slug` | 2 | 1 | 2 дня |
| `telemetry.analyses` | LLM-анализ батчей комментариев | `game_slug` | 2 | 1 | 2 дня |
| `telemetry.letsplays` | поиск летсплеев и резюме субтитров | `game_slug` | 2 | 1 | 2 дня |
| `telemetry.errors` | технические ошибки, ретраи, consumer errors | `run_id` → `game_slug` → `system` | 2 | 1 | 3 дня |

Параметры создания:

```text
partitions=2
replication.factor=1
cleanup.policy=delete
compression.type=zstd
min.insync.replicas=1

retention.ms:
  telemetry.runs            = 172800000   # 2 дня
  telemetry.game_cards      = 172800000
  telemetry.comments        = 172800000
  telemetry.analyses        = 172800000
  telemetry.letsplays       = 172800000
  telemetry.errors          = 259200000   # 3 дня
```

Топики создаются явно скриптом `init-topics.sh` (`rpk topic create ... -p 2 -r 1`), который вшит
в кастомный образ Redpanda и запускается через `post_start` hook при старте брокера. Не через
auto-create: иначе число партиций и retention будут дефолтными. Отдельных host-скриптов и
one-shot init-контейнера для этого нет.

### 1.3. Конверт события

Один конверт для всех топиков, JSON UTF-8:

```json
{
  "schema_version": 1,
  "event_id": "uuid",
  "occurred_at": "2026-12-07T12:00:00.123Z",
  "producer": "metacritic-research",
  "run_id": "run-20261207T120000-a1b2",
  "research_id": 42,
  "event_type": "game.added",
  "stage": "enrich",
  "level": "info",
  "status": "success",
  "message": "добавлена игра Elden Ring",
  "entity": {"game_slug": "elden-ring", "game_title": "Elden Ring"},
  "metrics": {},
  "error": null,
  "data": {}
}
```

Правила:

- `event_id` генерируется один раз при создании события (UUID4).
- `run_id` — UUID/строка, генерируется в начале прогона, общая для всех событий этого прогона.
- `research_id` появляется после `save_research`; до этого поля может не быть.
- `stage` — `collect | enrich | comments | analyze | letsplay | web | system`.
- `status` — `success | failed | empty | skipped`.
- `message` — человекочитаемая строка для live-лога.
- `entity` — бизнес-ключи (`game_slug`, `game_title`, `platform`, `review_type`), не полные тексты.
- `metrics` — числа/длительности/счётчики.
- `error` — `{type, message, retryable}` для доменных ошибок.
- `data` — дополнительные поля события.

В телеметрию НЕ кладём:

- сырой HTML;
- полные quotes комментариев;
- transcripts летсплеев;
- полные описания игр;
- секреты, API-ключи, заголовки авторизации.

### 1.4. Каталог событий

#### `telemetry.runs`

| event_type | Когда | Основные поля |
|---|---|---|
| `run.started` | старт прогона | `run_id`, `data.kind` (`new_games`/`update_games`/`letsplay`), `data.trigger` (`manual`/`schedule`), `started_at` |
| `run.finished` | успешное завершение | `status=success`, `metrics.duration_ms`, счётчики прогона |
| `run.failed` | прогон упал | `status=failed`, `error`, `metrics.duration_ms` |
| `stage.started` | старт этапа | `stage`, `research_id` |
| `stage.finished` | конец этапа | `stage`, `status`, `metrics.duration_ms`, счётчики этапа |
| `stage.progress` | прогресс этапа (этап 3) | `stage`, `data.page`, `metrics.found_in_window`, `metrics.total` |
| `run.requested` | запрос запуска из web (этап 3) | `data.mode` (`check`/`reset`/`letsplay`), `data.game_count` |
| `run.reset` | обнуление дня (этап 3) | `metrics.deleted_researches` |
| `run.skipped` | запуск пропущен (этап 3) | `data.reason` (`busy`), `data.process` |
| `run.scheduled` | плановый запуск (этап 3) | `data.cron` |

Пояснение по «подгруппам»:

- **run-level**: `run.started`, `run.finished`, `run.failed`, `run.requested`, `run.reset`, `run.skipped`, `run.scheduled`;
- **stage-level**: `stage.started`, `stage.finished`, `stage.progress`;
- «Начался обход карточек игр» (`site_researcher.py:62`) — это `stage.started` с `stage=enrich`;
- «Начался обход New Release Games» и «Начался обход ALL Games» (`researcher_service.py:40,47`) —
  `stage.started`/`stage.progress` с `stage=collect`.

#### `telemetry.game_cards`

| event_type | Когда | Основные поля |
|---|---|---|
| `game.discovered` | игра найдена в карусели/листинге | `entity`, `data.source` (`carousel`/`listing`), `data.release_date`, `data.page`, `data.has_cover` |
| `game.added` | новая игра обогащена и добавлена | `entity`, `data.platforms`, `data.metascore`, `data.userscore`, `data.has_video`, `data.related_count`, `metrics.duration_ms` |
| `game.updated` | существующая игра обновлена | то же, что у `game.added` |
| `game.failed` | карточку не удалось обогатить | `status=failed`, `error`, `data.slug` |

#### `telemetry.comments`

| event_type | Когда | Основные поля |
|---|---|---|
| `comments.collection_started` | старт сбора для игры/типа | `entity`, `data.url` |
| `comments.collected` | собрана платформа | `entity`, `data.platform`, `metrics.total`, `metrics.new` |
| `comments.collection_failed` | Playwright/парсер упал на платформе | `status=failed`, `entity`, `data.platform`, `error` |
| `comments.collection_finished` | итог по игре/типу | `entity`, `metrics.platforms`, `metrics.total`, `metrics.new`, `metrics.errors`, `metrics.duration_ms` |

LLM-анализ сюда не входит — он в `telemetry.analyses`.

#### `telemetry.analyses`

| event_type | Когда | Основные поля |
|---|---|---|
| `analysis.started` | старт батча | `entity`, `data.platform`, `metrics.comments_count` |
| `analysis.finished` | батч обработан | `status` (`success`/`empty`/`failed`), `entity`, `data.platform`, `metrics.comments_count`, `metrics.summary_len`, `metrics.duration_ms`, `error` |
| `analysis.run_finished` | итог анализа прогона | `metrics.batches`, `metrics.empty`, `metrics.errors`, `metrics.duration_ms` |

`status=empty` — батч без комментариев («Комментариев не найдено»), LLM не вызывался.

#### `telemetry.letsplays`

| event_type | Когда | Основные поля |
|---|---|---|
| `letsplay.search_finished` | поиск/проверка ролика завершены | `status`, `entity`, `data.video_url`, `data.title`, `data.channel`, `data.views`, `data.upload_date`, `error` |
| `letsplay.summary_finished` | резюме субтитров готово/упало | `status`, `entity`, `data.video_url`, `metrics.summary_len`, `error` |

Доменные причины (`not_found`, `stale`, `mismatch`, `no_subtitles`, `empty_query`) — в `error.message`/`data.reason`,
это ожидаемые исходы, а не технические исключения.

#### `telemetry.errors` (этап 3)

| event_type | Когда | Основные поля |
|---|---|---|
| `error` | техническая ошибка/ретрай | `stage`, `data.component`, `error.type`, `error.message`, `data.context`, `data.attempt`, `error.retryable` |
| `consumer.error` | консьюмер не смог разобрать событие | `data.topic`, `data.partition`, `data.offset`, `error` |
| `platform.not_found` | платформа из dropdown отсутствует в справочнике | `data.game_slug`, `data.review_type`, `data.platform`, severity=warning |

### 1.5. Политика ошибок

Чтобы не дублировать события, действует правило одного места:

1. **Доменная ошибка** (юнит работы завершился неуспешно, но это ожидаемый исход) → событие с `status=failed`
   в доменный топик, без дубля в `telemetry.errors`:
   - `game.failed`;
   - `comments.collection_failed`;
   - `analysis.finished` со `status=failed`;
   - `letsplay.search_finished`/`letsplay.summary_finished` со `status=failed`.
2. **Техническая ошибка** (нет доменного события или это низкоуровневый сбой) → `telemetry.errors`:
   - HTTP-ретраи Metacritic (каждая попытка, `attempt`);
   - падение карусели/листинга;
   - ошибки БД;
   - ошибки веб-слоя и планировщика;
   - `platform.not_found`;
   - ошибки консьюмера.
3. Полный стектрейс остаётся в `error.log`; в Kafka — только тип, сообщение и контекст.

Маппинг текущих `rl.error`:

| Источник | Куда |
|---|---|
| `MetacriticClient.get_slow` retry | `telemetry.errors` / `error`, stage=collect/enrich, attempt |
| падение карусели | `telemetry.errors` / `error`, stage=collect |
| `enrich`/`fill_game_params` ошибка игры | `telemetry.game_cards` / `game.failed` |
| ошибка Playwright по платформе | `telemetry.comments` / `comments.collection_failed` |
| `PLATFORM NOT FOUND` | `telemetry.errors` / `platform.not_found`, warning |
| ошибка LLM в анализе | `telemetry.analyses` / `analysis.finished`, status=failed |
| ошибка yt-dlp/LLM в летсплеях | `telemetry.letsplays` / `..._finished`, status=failed |
| ошибка веб-запуска | `telemetry.errors` / `error`, stage=web |

### 1.6. Ключи, партиции, порядок

- `telemetry.runs`: ключ `run_id` — все события прогона в одной партиции, удобно для replay.
- `telemetry.game_cards`, `telemetry.comments`, `telemetry.analyses`, `telemetry.letsplays`: ключ `game_slug` —
  порядок в рамках игры; события разных игр распределяются по партициям.
- `telemetry.errors`: ключ `run_id`, если есть, иначе `game_slug`, иначе `system`.
- 2 партиции дают порядок внутри ключа, но не глобальный. Live-лог сортирует события по `occurred_at`
  в окне 200–500 мс (или отображает по мере прихода).
- RF=1 — только для демо/тренировки; отказоустойчивости нет. Позже: 3 брокера, RF=3,
  `min.insync.replicas=2`, `acks=all` станет реальным подтверждением реплик.

### 1.7. Доставка: at-least-once + идемпотентность

- At-most-once НЕ используем: потеря сообщений — не «честный лог».
- Exactly-once (транзакционный продюсер + `read_committed`) для телеметрии не нужен: это усложняет
  продюсер и не решает сквозную доставку до браузера.
- Используем:
  - продюсер `acks=all`, `enable.idempotence=true`, `max.in.flight.requests.per.connection=5`,
    `retries` большие, `linger.ms=10`, `compression.type=zstd`;
  - at-least-once;
  - дедупликацию на консьюмере по `event_id` (LRU на 10 000 событий).
- `enable.idempotence` убирает дубли от внутренних ретраев продюсера, но не от повторной публикации
  одного и того же события приложением. Поэтому `event_id` создаётся один раз, а консьюмер отбрасывает
  уже виденные `event_id`.
- Продюсер один на процесс (`confluent-kafka` thread-safe). Публикация асинхронная, пайплайн не блокируется.
  При переполнении буфера — счётчик `dropped` + запись в `error.log`.
- При shutdown — `producer.flush(timeout)`.

### 1.8. activity.log отключается

- `logging.activity_to_file: false` — `RunLogger.activity()` только публикует событие в Kafka.
- `access.log` и `error.log` остаются.
- Запуск валидирует конфиг: если `broker.enabled=false` и `activity_to_file=false` — ошибка конфигурации
  (нельзя остаться без единого приёмника activity).
- Прямой путь без файла: `RunLogger → Kafka → consumer → SSE → браузер`.
- История для UI:
  - веб-консьюмер держит кольцевой буфер последних 200–500 событий в памяти;
  - при подключении SSE браузер получает буфер + живые события;
  - после рестарта веб-процесса история ограничена буфером; при необходимости добавить
    `/api/activity/history?limit=N`, который читает последние N событий из Kafka по времени
    (без промежуточного файла). Реализация history — опционально в этапе 3.
- Если брокер недоступен: live-лог не работает, но пайплайн продолжает работать; ошибки публикации
  пишутся в `error.log`. Это осознанный trade-off отказа от activity-файла.

### 1.9. Пример последовательности событий

Один прогон `new_games` + `update_games`:

```text
telemetry.runs        run.started            run_id=R1, kind=new_games, trigger=manual
telemetry.runs        stage.started          stage=collect
telemetry.runs        stage.progress         stage=collect, page=1, found_in_window=20
telemetry.runs        stage.progress         stage=collect, page=2, found_in_window=3
telemetry.runs        stage.finished         stage=collect, metrics.pages=2
telemetry.runs        stage.started          stage=enrich
telemetry.game_cards  game.discovered        slug=a, source=carousel
telemetry.game_cards  game.added             slug=a, platforms=[PC], metascore=94
telemetry.game_cards  game.updated           slug=b, metascore=81
telemetry.game_cards  game.failed            slug=c, error.type=TimeoutError
telemetry.runs        stage.finished         stage=enrich
telemetry.runs        stage.started          stage=comments
telemetry.comments    comments.collection_started   slug=a, type=user
telemetry.comments    comments.collected             slug=a, type=user, platform=PC, total=12, new=7
telemetry.comments    comments.collection_finished   slug=a, type=user, platforms=2, total=12, new=7
telemetry.runs        stage.finished         stage=comments
telemetry.runs        stage.started          stage=analyze
telemetry.analyses    analysis.started       slug=a, type=user, platform=PC, comments_count=12
telemetry.analyses    analysis.finished      slug=a, type=user, platform=PC, status=success, summary_len=840
telemetry.analyses    analysis.finished      slug=b, type=critic, platform=PC, status=empty
telemetry.runs        stage.finished         stage=analyze
telemetry.runs        run.finished           run_id=R1, metrics.batches=30, errors=2
```

Летсплеи — отдельный прогон:

```text
telemetry.runs        run.started                 run_id=R2, kind=letsplay, trigger=manual
telemetry.letsplays   letsplay.search_finished    slug=a, status=success, video_url=...
telemetry.letsplays   letsplay.search_finished    slug=b, status=failed, reason=stale
telemetry.letsplays   letsplay.summary_finished   slug=a, status=success, summary_len=1200
telemetry.letsplays   letsplay.summary_finished   slug=b, status=failed, reason=no_subtitles
telemetry.runs        run.finished                run_id=R2, metrics.ok=1, errors=1
```

---

## 2. Этап 1 — установка и настройка Redpanda

**Цель:** поднять локальный Redpanda, создать топики, подключить Python-клиент и режим «телеметрия
выключена» по умолчанию. Всё разворачивается только через `docker-compose.yml`; отдельных скриптов
на хосте нет. Пайплайн и activity-лог пока не меняются.

### Что делаем

1. `docker-compose.yml` в корне — единственный источник запуска:
   - `redpanda`: single-node, **кастомный образ** (`build: ./infra/brocker`, base pinned
     `redpandadata/redpanda`), `--mode=dev-container --smp=1 --memory=1G --overprovisioned`;
     два listener’а: internal `redpanda:9092` для контейнеров и external `localhost:19092` для приложения;
     ports `19092:19092`, `9644:9644`; named volume `redpanda-data:/var/lib/redpanda/data`;
     healthcheck `rpk cluster health --exit-when-healthy`;
     `post_start: /usr/local/bin/init-topics.sh` — создание топиков внутри уже запущенного брокера.
   - отдельного `redpanda-init` one-shot сервиса НЕТ: топики создаёт hook, официальный entrypoint
     Redpanda не переопределяется.
   - `console`: Redpanda Console под profile `console` (по умолчанию не поднимается), порт 8080,
     `KAFKA_BROKERS: redpanda:9092`, Admin API `http://redpanda:9644`.
   - `kafka-cli`: опциональный отдельный контейнер под profile `tools` с образом `apache/kafka`
     (те же Kafka CLI-скрипты + JRE внутри), `sleep infinity`, `KAFKA_HEAP_OPTS=-Xms64m -Xmx256m`,
     без портов; команды через `docker compose exec kafka-cli /opt/kafka/bin/... --bootstrap-server
     redpanda:9092`. Host JRE и копия Kafka-дистрибутива в репозитории не нужны.
   - Вспомогательные артефакты брокера — в `infra/brocker/`: `Dockerfile`, `init-topics.sh`, `README.md`;
     `redpanda.yaml`/`console.yaml`/`bootstrap.yaml`/`certs/` добавляются только при реальной
     необходимости. Данные брокера — в named volume, не в репозитории.
2. `infra/brocker/Dockerfile` + `init-topics.sh`:
   - Dockerfile: `ARG REDPANDA_VERSION`, `FROM redpandadata/redpanda:${REDPANDA_VERSION}`,
     `COPY --chmod=0755 init-topics.sh /usr/local/bin/init-topics.sh`; entrypoint не меняется.
   - Скрипт ждёт `rpk cluster health`, затем идемпотентно создаёт 6 топиков из раздела 1.2
     (`-p 2 -r 1`, retention 2/3 дня, zstd, delete, `--if-not-exists`); при неудаче — ненулевой exit.
   - `post_start` требует Compose ≥ 2.30 (в проекте 2.40); после правок скрипта нужен
     `docker compose up -d --build`.
3. `infra/brocker/README.md`: подробный runbook брокера (порты/listeners, топики, healthcheck,
   Console profile, reset, env-переопределения, troubleshooting, Dockerfile/post_start). Основной
   `README.md` ссылается на него.
4. `requirements.txt`: добавить `confluent-kafka` (зависимость хост-приложения, не контейнера).
5. `config.example.yaml`: секция
   ```yaml
   broker:
     enabled: false          # этап 1: выключено
     bootstrap_servers: localhost:19092   # external listener из compose
     client_id: metacritic-research
     consumer_group: metacritic-live-log
     topics:
       runs: telemetry.runs
       game_cards: telemetry.game_cards
       comments: telemetry.comments
       analyses: telemetry.analyses
       letsplays: telemetry.letsplays
       errors: telemetry.errors
   logging:
     activity_to_file: true  # этап 2 переключит на false
   ```
6. `README.md`: обновить установку/запуск — prerequisite Docker Desktop, `docker compose up -d --build`,
   `docker compose --profile console up -d`, `docker compose --profile tools up -d kafka-cli`
   (опционально), порты (19092/9644/8080), список топиков, `docker compose down` и `docker compose down -v`
   для сброса. Отметить, что отдельные host-скрипты, one-shot init-контейнер и host `rpk`/JRE не нужны;
   ссылка на `infra/brocker/README.md` за деталями.
7. Проверка: `docker compose up -d --build` (hook создаёт топики), `docker compose exec -T redpanda rpk cluster health`,
   `docker compose exec -T redpanda rpk topic list`, тестовое produce/consume через `docker compose exec`
   или Console.

### Критерии успеха

1. `docker compose up -d --build` поднимает Redpanda, healthcheck зелёный; `post_start` создал топики,
   отдельного `redpanda-init` контейнера нет.
2. Все 6 топиков существуют: 2 партиции, RF=1, retention 2/3 дня; проверено `rpk topic describe`/Console.
3. `docker compose --profile console up -d` открывает Console на `:8080` и показывает топики/тестовое сообщение.
4. `docker compose --profile tools up -d kafka-cli` поднимает CLI-контейнер; команда
   `kafka-topics.sh --bootstrap-server redpanda:9092 --list` видит 6 топиков; host JRE не нужен.
5. Приложение стартует с `broker.enabled=false` и `bootstrap_servers: localhost:19092`, ведёт себя как раньше.
6. В репозитории нет host-скриптов запуска Redpanda, one-shot init-контейнера и копии
   Kafka-дистрибутива; всё описано в `docker-compose.yml`, вспомогательные артефакты брокера —
   `infra/brocker/Dockerfile`, `init-topics.sh`, `README.md`.
7. `README.md` и `infra/brocker/README.md` обновлены: запуск, порты, топики, сброс, роль Docker, Kafka CLI.
8. Все существующие тесты (`pytest`) зелёные.

---

## 3. Этап 2 — бизнес-телеметрия

**Цель:** перевести activity-события на Kafka, включить live-лог из топиков и отключить `activity.log`.
Домены: runs, game_cards, comments, analyses, letsplays.

### Что делаем

1. Новые модули:
   - `src/telemetry/__init__.py`;
   - `src/telemetry/events.py` — конверт, `new_event_id`, `make_event`, сериализация в JSON;
   - `src/telemetry/publisher.py` — `EventPublisher` protocol, `NoopPublisher`, `KafkaPublisher`;
   - `src/telemetry/consumer.py` — `KafkaLogConsumer` (подписка на все топики, дедуп по `event_id`).
2. `RunLogger`:
   - опциональный `publisher`;
   - `activity_to_file` из конфига; при `false` activity не пишется в файл;
   - `activity()`/`info()`/`error()` сохраняют сигнатуры; добавляются типизированные helpers или `emit(...)`;
   - `current_run_id` для событий из рабочих потоков.
3. `run_id`:
   - генерируется в `_run_all_steps` / `_run_letsplay` / планировщике;
   - передаётся в `SiteResearcher.research_*` или хранится в `RunLogger`;
   - `research_id` добавляется в события после `save_research`.
4. `SiteResearcher`:
   - `run.started`, `run.finished`, `run.failed`;
   - `stage.started`/`stage.finished` для collect/enrich/comments/analyze/letsplay.
5. `ResearcherService`:
   - `collect_today` → `game.discovered` (по играм) + `stage.progress` (сбор);
   - `enrich_game_cards` → `game.added` / `game.failed`;
   - `fill_game_params` → `game.updated` / `game.failed`;
   - `collect_comments` → `comments.collection_started/collected/collection_failed/collection_finished`;
   - `analyze_comments` → `analysis.started/analysis.finished/analysis.run_finished`;
   - `find_letsplays` → `letsplay.search_finished`;
   - `summarize_letsplays` → `letsplay.summary_finished`.
6. Веб:
   - consumer в lifespan (если `broker.enabled=true`);
   - `EventBroadcaster` получает события из consumer и раздаёт через SSE;
   - новый `/api/activity/stream` (SSE) или расширение `/api/events` полем `type`;
   - вкладка activity на странице настроек переключается с polling на `EventSource`;
   - `/api/activity` остаётся только как fallback при `activity_to_file=true`.
7. Конфиг: `broker.enabled=true`, `logging.activity_to_file=false`.
8. `README.md`: описать новый режим — activity-лог больше не пишется в файл, live-лог идёт
   Kafka → consumer → SSE; как включить debug-файл `activity_to_file: true`; что делать,
   если брокер недоступен (live-лог не работает, пайплайн продолжает работать).
9. Тесты: fake publisher, проверка конверта/роутинга/дедупа; тесты не требуют брокера.

### Критерии успеха

1. `activity.log` не создаётся/не пополняется при `activity_to_file=false`.
2. Live-лог в UI приходит через SSE из Kafka, без polling activity-файла.
3. Для одного прогона в топиках видна последовательность: `run.started` → этапы → доменные события →
   `run.finished`.
4. `comments` и `analyses` — отдельные топики; события сбора и LLM-анализа не смешиваются.
5. Повторная доставка события не приводит к дублю в UI (дедуп по `event_id`).
6. При остановленном брокере пайплайн продолжает работать; ошибки публикации видны в `error.log`.
7. `README.md` обновлён: activity через Kafka/SSE, отключение activity-файла, fallback при недоступном брокере.
8. Все тесты зелёные.

---

## 4. Этап 3 — техническая телеметрия

**Цель:** добавить ошибки, прогресс сбора, control-plane события, защиту консьюмера и метрики.
Это последний этап, чтобы не смешивать бизнес-события с диагностикой.

### Что делаем

1. `telemetry.errors`:
   - маппинг всех `rl.error` по таблице 1.5;
   - `error` с `stage/component/type/message/context/attempt/retryable`;
   - `platform.not_found` как warning;
   - полный стектрейс — только в `error.log`.
2. `stage.progress` в `telemetry.runs`:
   - страницы листинга (`page`, `found_in_window`, `total`);
   - carousel (`found`);
   - `fill_game_params` (`games`, `updated`);
   - итоги батчей анализа (batches/empty/errors/duration).
3. Control-plane в `telemetry.runs`:
   - `run.requested` из `/api/run` и `/api/letsplay/run`;
   - `run.reset` (сколько ресерчей удалено);
   - `run.skipped` (busy + имя процесса);
   - `run.scheduled`.
4. Защита консьюмера:
   - `consumer.error` при ошибке парсинга события (topic/partition/offset);
   - опционально `telemetry.dlq` для «плохих» сообщений (если хочется потренировать DLQ).
5. Метрики/health:
   - счётчик `producer_dropped` (переполнение буфера);
   - статус брокера и consumer (last offset/time);
   - endpoint `/api/telemetry/health` (или расширение `/api/run/status`);
   - `flush` продюсера при shutdown.
6. Тесты: маппинг ошибок, progress/control-plane события, consumer error, отсутствие секретов в payload.

### Критерии успеха

1. Технические ошибки видны в live-логе с `stage/component/type` и не дублируются с доменными
   `status=failed` событиями.
2. Прогресс сбора (страницы, found_in_window) виден в UI/Console.
3. Видны control-plane события: запуск, reset, skip по busy, плановый запуск.
4. Ошибка парсинга одного события не роняет консьюмер; она фиксируется в `telemetry.errors`/DLQ.
5. `producer_dropped` доступен и увеличивается только при переполнении буфера.
6. В событиях нет ключей, полных quotes/transcripts/описаний и сырого HTML.
7. Все тесты зелёные.

---

## 5. Файлы (план изменений)

| Файл | Этап | Что |
|---|---|---|
| `docker-compose.yml` | 1 | Redpanda (custom build + `post_start`) + Console/Kafka CLI профили, dual listeners, volume, healthcheck; без `redpanda-init` |
| `infra/brocker/Dockerfile` | 1 | тонкий образ Redpanda со вшитым `init-topics.sh` |
| `infra/brocker/init-topics.sh` | 1 | ожидание health + идемпотентное создание 6 топиков (2p/1r, retention 2/3 дня) |
| `infra/brocker/README.md` | 1 | runbook брокера: Dockerfile/post_start, порты/listeners, топики, Console, reset, troubleshooting |
| `infra/brocker/redpanda.yaml`, `console.yaml`, `bootstrap.yaml`, `certs/` | 1+ | опционально, только при реальной необходимости; в MVP не создаём |
| `.gitignore` | 1 | игнор локальной копии Kafka-дистрибутива (`infra/brocker/kafka/`) |
| `README.md` | 1–2 | запуск через compose, порты/топики, activity через Kafka/SSE, fallback |
| `requirements.txt` | 1 | `confluent-kafka` |
| `config.example.yaml` | 1 | секция `broker`, `logging.activity_to_file` |
| `src/telemetry/events.py` | 2 | конверт, `event_id`, сериализация |
| `src/telemetry/publisher.py` | 2 | `NoopPublisher`, `KafkaPublisher` |
| `src/telemetry/consumer.py` | 2 | `KafkaLogConsumer`, дедуп |
| `src/utils/logger.py` | 2 | publisher, `activity_to_file`, `current_run_id` |
| `src/processors/site_researcher.py` | 2 | run/stage события, `run_id` |
| `src/services/researcher_service.py` | 2 | доменные события |
| `web/app.py` | 2–3 | lifespan consumer, SSE, health, control-plane |
| `web/static/js/app.js` | 2 | activity через `EventSource` |
| `src/clients/*` | 3 | контекст ошибок (stage/component/attempt) |
| `tests/agent/test_telemetry_events.py` | 2 | конверт/сериализация |
| `tests/agent/test_telemetry_publisher.py` | 2 | fake/Noop, роутинг, dropped |
| `tests/agent/test_telemetry_consumer.py` | 2–3 | дедуп, consumer error |
| `plan/02_DevPlan2.md` | — | этот документ |

---

## 6. Тесты и проверка

- Все существующие 72 теста остаются зелёными на каждом этапе.
- Юнит-тесты телеметрии не требуют запущенного брокера: fake publisher/consumer.
- Интеграционная проверка с Redpanda — вручную или отдельным маркером (`@pytest.mark.integration`),
  не в основном CI.
- Проверка вручную:
  1. `docker compose up -d --build` (redpanda + `post_start` создаёт топики);
  2. `pytest`;
  3. запуск `/api/run`;
  4. `docker compose exec -T redpanda rpk topic consume telemetry.runs --num 10` / Console;
  5. открыть настройки → activity: события идут через SSE;
  6. остановить Redpanda → пайплайн работает, live-лог недоступен, ошибки в `error.log`.

---

## 7. Открытые решения (зафиксированы по умолчанию)

1. `activity.log` отключается; live-лог идёт напрямую Kafka → consumer → SSE. `access.log`/`error.log`
   остаются. Debug-флаг `logging.activity_to_file: true` возвращает файл.
2. Комментарии и LLM-анализ разделены: `telemetry.comments` и `telemetry.analyses`.
3. Ошибки не дублируются: доменные `status=failed` — в доменном топике, технические — в
   `telemetry.errors` (таблица 1.5).
4. Ключи: `run_id` для runs/errors, `game_slug` для доменных топиков.
5. 2 партиции × RF=1, retention 2 дня (домены) / 3 дня (ошибки), zstd.
6. Доставка: at-least-once + `enable.idempotence` + дедуп по `event_id` на консьюмере; без EOS.
7. Бизнес-телеметрия — этап 2, техническая (ошибки/прогресс/control-plane/health) — этап 3.
8. Всё разворачивается и настраивается только через `docker-compose.yml` в корне (redpanda,
   console/tools profiles): host-скриптов установки/создания топиков нет. Приложение на хосте
   подключается к external listener `localhost:19092`. Kafka CLI — отдельный контейнер `kafka-cli`
   (profile `tools`) с официальным образом `apache/kafka`; host JRE и копия Kafka-дистрибутива
   в репозитории не нужны. Топики создаёт `init-topics.sh`, вшитый в кастомный образ Redpanda и
   запускаемый через `post_start`; отдельного one-shot init-контейнера нет. Вспомогательные
   артефакты брокера — `infra/brocker/Dockerfile`, `init-topics.sh`, `README.md`; остальные
   конфиги — по необходимости. После правок скрипта/докерфайла нужен `docker compose up -d --build`.
9. `README.md` обновляется в этапах 1–2: запуск через compose, порты/топики, отключение activity-файла,
   live-лог через Kafka/SSE и поведение при недоступном брокере; детали брокера — в
   `infra/brocker/README.md`.
