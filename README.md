# Metacritic Research

## О сервисе

**Деморолик:** [смотреть на RUTUBE](https://rutube.ru/video/557802efc0132548782cf4ef039c896b/)

**Краткое описание:** сервис мониторинга новых релизов игр на Metacritic. Автоматически собирает свежие публикации (карусель New Releases + листинг), обогащает карточки игр (скоры, платформы, даты релиза, видео), собирает отзывы критиков и игроков, анализирует их через LLM (OpenCode Zen Go), ищет и резюмирует летсплеи на YouTube. Управление — через веб-интерфейс в стиле Metacritic, запуск процессов — по расписанию или вручную.

Wibe-code проект: [листинг разработки](https://github.com/e-sendbox/game_aggregator/blob/main/plan/01_DevPlan.md)

### Ключевые функциональности
- **Сбор новых релизов:** карусель New Releases с главной + листинг `/browse/game/all/all/all-time/new/`, окно выборки настраивается (1–3 дня).
- **Обогащение карточек:** developer, описание, скоры (метаскор/юзерскор, в т.ч. по платформам), дата релиза, видео-трейлер, похожие игры, платформы.
- **Сбор отзывов:** комментарии критиков и игроков по платформам (Playwright, dropdown платформ), дедупликация по хэшу текста.
- **LLM-анализ отзывов:** суммаризация по батчам (игра × тип × платформа) с выжимкой «что хорошо / что плохо / особенности».
- **Летсплеи:** интеллектуальный поиск роликов на YouTube (LLM + yt-dlp), проверка свежести и соответствия игре, скачивание авто-субтитров, LLM-резюме игрового опыта.
- **Статусы ресерчей:** фиксация недообработанных игр (`unsuccess_ids`), их повторная обработка в следующих ресерчах.
- **Веб-морда:** список игр с фильтрами/сортировкой/пагинацией, карточка игры, страница настроек с проверкой соединения LLM/эмбеддингов, колокольчики-уведомления о ресерчах, блокировка кнопок запуска по активной записи Redis и live-лог активности через SSE.
- **Расписание:** автоматический запуск ресерча игр по cron-строке (раз в час), пропуск при активной записи запуска в Redis.


---

## Техническая документация

### Инструкция установки

Требования: Python 3.10+, доступ к интернету (Metacritic, YouTube, OpenCode Zen Go, Jina AI), ключи `ZEN_API_KEY` и `JINA_API_KEY` в окружении. Для локального брокера телеметрии — Docker Desktop с Docker Compose v2.

```bash
# 1. Клонировать проект и перейти в папку
cd Gtest

# 2. Установить зависимости
pip install -r requirements.txt

# 3. Установить браузер для Playwright (сбор отзывов)
python -m playwright install chromium

# 4. Создать локальные конфиги из примеров (оба игнорируются git)
cp config.example.yaml config.yaml
cp .env.example .env
#    в .env задать свои REDPANDA_*_PASSWORD: они нужны брокеру
#    в config.yaml → web.auth задать username, password_hash (python -m web.auth hash),
#    realm и csrf_secret (python -m web.auth secret) — подробности ниже

# 5. Накатить схему базы данных (идемпотентно — безопасно вызывать повторно)
python setup_db.py

# 6. Поднять локальные сервисы: Redis (буфер сбора, AOF) и Redpanda (телеметрия).
#    Приложение отправляет телеметрию и live-лог в Kafka при broker.enabled: true
#    в config.yaml (по умолчанию false). Подробности — infra/brocker/README.md.
docker compose up -d --build
# Redpanda Console (по требованию): docker compose --profile console up -d

# 7. Настроить окружение:
#    - export ZEN_API_KEY=...   # ключ LLM (OpenCode Zen Go)
#    - export JINA_API_KEY=...  # ключ эмбеддингов Jina

# 8. Запустить
python main.py
```

Сервис поднимется на `http://localhost:8000` (порт и хост в `config.yaml` → `web`).
Перед запуском заполни секцию `web.auth` в `config.yaml` — см. раздел «Доступ: Basic Auth и CSRF».

### Доступ: Basic Auth и CSRF

Веб-интерфейс, все `/api/*`, SSE и статика закрыты HTTP Basic Auth
(проверка в ASGI-middleware, отдельный reverse proxy не нужен). Документация `/docs`,
`/docs/oauth2-redirect`, `/redoc` и `/openapi.json` открыта без пароля.
Параметры в `config.yaml` → `web.auth`:

- `username` — логин (пример: `admin`);
- `password_hash` — scrypt-хеш пароля, генерируется командой `python -m web.auth hash` (пароль вводится интерактивно);
- `realm` — имя realm в системном окне браузера;
- `csrf_secret` — случайный секрет для CSRF-токена, генерируется командой `python -m web.auth secret`.

Авторизация всегда включена: без валидной секции `web.auth` приложение не запускается.
При первом открытии страницы браузер показывает системное окно Basic Auth и запоминает креды.

Запросы `POST`/`PUT`/`PATCH`/`DELETE` требуют заголовок `X-CSRF-Token`; браузерный интерфейс берёт
токен из meta-тега страницы и добавляет его сам. Программно токен доступен через `GET /api/auth/csrf`
после Basic Auth. Для изменяющих методов также проверяется same-origin `Origin`/`Referer`.

Basic Auth по HTTP передаёт пароль в base64, поэтому наружу сервис публикуется только через HTTPS
(TLS на uvicorn или внешний HTTPS-балансировщик/платформа).

Брокер телеметрии слушает хост на `localhost:19092` (Kafka API), Admin API — `localhost:9644`,
Console — `http://localhost:8080` (только при запуске с profile `console`). Kafka CLI доступен
в отдельном контейнере `kafka-cli` под профилем `tools`:
`docker compose --profile tools up -d kafka-cli`, затем команды с
`--command-config /tmp/client.properties` (файл создаётся по инструкции `infra/brocker/README.md`).
Остановка: `docker compose down`; если Console или Kafka CLI запускались с профилем —
`docker compose --profile console --profile tools down` или `docker compose stop console kafka-cli`.
Полный сброс демо-данных: `docker compose down -v`.

### Live-лог и телеметрия

При `broker.enabled: true` в `config.yaml` приложение публикует события в `telemetry.*` через
SASL/SCRAM с общими кредами `REDPANDA_ADMIN_USER` / `REDPANDA_ADMIN_PASSWORD` из `.env`.
Веб-приложение поднимает фонового Kafka-консьюмера (группа `metacritic-live-log`) и отдаёт live-лог
на вкладке `activity` страницы настроек через отдельный SSE `/api/activity/stream`.

Если брокер выключен (`broker.enabled: false`) или недоступен, пайплайн продолжает работать,
а вместо содержимого activity-лога показывается плашка «Брокер выключен — телеметрия недоступна» /
«Брокер недоступен — телеметрия недоступна». `access.log` и `error.log` остаются техническими логами.

### Redis-буфер сбора

Сбор игр (`research_new_game`) пишет в Redis Stream `research:collect` только `page`-записи:
карусель и страницы листинга. Маркеры завершения/ошибки и state hash не ведутся — итог шага
возвращается пайплайну напрямую. Redis поднимается в `docker-compose.yml` с AOF
(`appendonly yes`, `appendfsync everysec`), томом `redis-data` и портом `127.0.0.1:6379`.
Параметры подключения — `config.yaml` → `redis` (см. `config.example.yaml`);
`redis.page_write_attempts` задаёт общее число попыток записи одной `page`-записи (1 первая + 2 повтора).

После успешного сбора пайплайн синхронно вызывает воркер (`CollectWorkerService`). Воркер не
слушает Redis в фоне: он читает все накопленные `page`-записи (включая хвосты прошлых сбоев и
kill), дедуплицирует игры по `slug`, делает UPSERT новых записей в `games`
(`ON CONFLICT(slug) DO NOTHING`), сохраняет `Research` и служебную запись `collect_runs`,
возвращает `research_id` и счётчики. Ошибки парсинга страниц/карточек сохраняются в
`collect_errors` в той же транзакции, что и `Research`. Записи удаляются из Redis только после
успешной регистрации; при ошибке регистрации они остаются для следующего ресерча.
Для новых таблиц после обновления нужно прогнать `python setup_db.py`.
После регистрации `Research` цепочка продолжает работу: для новых игр выполняются
enrich → сбор комментариев → LLM-анализ, затем `research_upd_game` обрабатывает
существующие игры и финализирует `Research`.
Проверка:

```bash
docker compose exec redis redis-cli CONFIG GET appendonly
docker compose exec redis redis-cli XLEN research:collect
```

### Запуск ресерча отдельным процессом

Веб-приложение запускает ресерч одноразовым процессом `python -m research_worker` (`research_worker.py`
в корне проекта) через `subprocess.Popen`; воркер создаёт `SiteResearcher`, выполняет шаги и завершается.
Перед запуском в Redis занимается ключ `research:run` (`SET ... NX EX 60`, стартовый TTL
`redis.run_initial_ttl_seconds`) со значением `{"pid", "type", "expires_at"}`, где `type` —
`research` или `letsplay`; `reset` передаётся флагом `--reset` процессу `research`. Активной
считается запись с `expires_at` больше текущего времени. Воркер продлевает свою запись
daemon-потоком heartbeat раз в 15 секунд: первый `renew` выполняется сразу при старте и переводит
запись на рабочий TTL 30 секунд (`expires_at = now + 30`), при потере блокировки воркер
останавливает ресерч с ошибкой, а в `finally` атомарно удаляет свою запись. Веб-интерфейс и API
читают `/api/run/active` для блокировки кнопок и повторного запуска; при активной записи повторный
запуск получает HTTP 409. `RunRegistry` находится в `src/services/run_registry.py`.

### Архитектура

| Компонент | Технологии |
|---|---|
| Веб-приложение | FastAPI + Uvicorn, Jinja2 (шаблоны), vanilla JS + CSS (стиль Metacritic, тёмная тема) |
| База данных | SQLite (SQLAlchemy 2.x), таблицы: `games`, `researches`, `collect_runs`, `collect_errors`, `game_param`, `platform`, `platform_relation`, `comments`, `analyses`, `letsplays`, `researches_letsplay` |
| HTTP-клиент Metacritic | `requests` (UA, таймауты, `http.request_attempts`, паузы) |
| Парсинг | BeautifulSoup (листинг, карточки, JSON-LD, Nuxt-пайлоад главной) |
| Браузерный сбор отзывов | Playwright (headless Chromium), закрытие cookie-баннера, выбор платформ из dropdown |
| LLM | OpenCode Zen Go (OpenAI-совместимый `/chat/completions`), промпты в `prompts/`, `LLMError`/`CommentError` маски ошибок |
| Эмбеддинги | Jina AI (`/embeddings`, `jina-embeddings-v5-text-small`, 768) |
| YouTube | yt-dlp (поиск, проверка роликов, авто-субтитры) |
| Расписание | собственный крон-парсер (5 полей), фоновый поток в приложении |
| Живой лог активности | Server-Sent Events (SSE) `/api/activity/stream` из Kafka-консьюмера |
| Брокер телеметрии | Redpanda в Docker Compose: 6 топиков, 2 партиции, RF=1; при `broker.enabled: true` приложение публикует `telemetry.*` и показывает live-лог через SSE; при выключенном/недоступном брокере в интерфейсе плашка отключения |
| Redis-буфер сбора | Redis в Docker Compose с AOF: стрим `research:collect` с `page`-записями, синхронный воркер по вызову пайплайна |
| Запуск ресерча | Ключ `research:run` в Redis (`pid`, `type`, `expires_at`), одноразовый процесс `research_worker.py` с heartbeat, блокировка кнопок по `expires_at` |

### Структура проекта

```
Gtest/
├── main.py                  — точка входа: запуск веб-приложения (uvicorn)
├── research_worker.py       — точка входа одноразового процесса ресерча с heartbeat
├── setup_db.py              — накатка схемы БД при установке (идемпотентно)
├── docker-compose.yml       — Redis (AOF) + Redpanda (custom image + post_start) + Console/Kafka CLI профили
├── config.yaml              — локальная конфигурация (игнорируется git)
├── config.example.yaml      — шаблон конфига для клонирующих репозиторий
├── .env.example             — шаблон SASL-паролей брокера
├── .env                     — локальные SASL-пароли (игнорируется git)
├── requirements.txt         — зависимости Python
├── pytest.ini               — конфиг pytest: testpaths, pythonpath, markers
├── infra/
│   └── brocker/
│       ├── Dockerfile       — тонкий образ Redpanda со скриптом инициализации
│       ├── init-auth.sh     — создание SASL-пользователей и ACL
│       ├── init-topics.sh   — создание топиков после старта брокера (post_start)
│       └── README.md        — локальный Redpanda: запуск, порты, топики, сброс
├── plan/
│   ├── 01_DevPlan.md           — полный план разработки (шаги 0–18, критерии успеха)
│   └── 02_DevPlan2.md          — план телеметрии Redpanda (3 этапа)
├── prompts/
│   ├── analyze_batch.txt    — промпт LLM-анализа отзывов
│   ├── letsplay_search.txt  — промпт: сформировать поисковый запрос YouTube
│   ├── letsplay_pick.txt    — промпт: выбрать лучший ролик
│   └── letsplay_summary.txt — промпт: резюме субтитров летсплея
├── src/
│   ├── clients/             — внешние клиенты:
│   │   ├── metacritic.py    —   HTTP-клиент Metacritic (паузы, попытки)
│   │   ├── llm_client.py    —   клиенты LLM (Zen Go) и эмбеддингов (Jina)
│   │   ├── playwright_client.py — браузерный клиент (отзывы, dropdown)
│   │   ├── ytdlp.py         —   обёртка над yt-dlp
│   │   ├── redis.py         —   RedisStreamClient: публикация, чтение и удаление page-записей
│   │   └── kafka.py         —   KafkaConfig/KafkaClient/KafkaStatus (SASL, health, retry)
│   ├── processors/
│   │   └── site_researcher.py — слой приложения: оркестрация шагов и run/stage-события
│   ├── services/
│   │   ├── collect/              — синхронный воркер сбора и регистрация пула в БД
│   │   ├── researcher_service.py — примитивы сервисов + доменные события
│   │   ├── parser_service.py     — парсеры Metacritic (листинг, карточка, скоры, отзывы, Nuxt)
│   │   ├── events_service.py     — EventEnvelope, каталог событий, роутинг по топикам
│   │   ├── publisher_service.py  — публикация событий в Kafka
│   │   ├── run_registry.py       — RunRegistry: запись research:run в Redis (захват, PID, продление, удаление)
│   │   └── consumer_service.py   — фоновый Kafka-консьюмер live-лога, dedup, буфер
│   ├── utils/
│   │   ├── logger.py        — access/error-логи и emit телеметрии
│   │   └── scheduler.py      — cron-парсер и фоновый планировщик
│   ├── db.py                 — методы доступа к БД
│   └── models.py             — SQLAlchemy-модели
├── web/
│   ├── app.py                — FastAPI: роуты, запуск research_worker, /api/run/active, /api/activity/stream, Kafka-консьюмер
│   ├── auth.py               — Basic Auth/CSRF: scrypt-хеш, ASGI-middleware, CSRF-токен, CLI hash/secret
│   ├── context.py            — WebContext: лёгкие зависимости веба (БД, логи/телеметрия, URL Metacritic, LLM-клиенты)
│   ├── templates/            — Jinja2: base, games_list, game_card, settings (статус телеметрии)
│   └── static/               — CSS/JS/иконки (тёмная тема, форматирование LLM-текстов)
└── logs/                     — access.log, error.log (создаются при запуске)
```

### Структура автотестов

Автотесты отделены от кода приложения и делятся на unit, integration и e2e. Integration построены по схеме Service Object: тесты → steps → clients; тестовые данные — factories.

```text
tests/
├── unit/
│   ├── agent/                  — pytest приложения: парсеры, БД, сервисы, критерии, scheduler, Kafka/telemetry, web-шаблоны
│   │   └── fixtures/           — реальные HTML-файлы для тестов
│   └── kafka/                  — быстрые тесты без брокера: фабрики, дедуп, конфиг
├── integration/
│   ├── conftest.py             — маркер integration для тестов в tests/integration
│   └── kafka/
│       ├── conftest.py         — env, credentials, фикстуры admin/producer/consumer, topic и group factory с очисткой
│       ├── clients/            — API Object: обёртки над confluent-kafka
│       │   ├── config.py       — bootstrap + SASL/SCRAM, producer/consumer/admin конфиги
│       │   ├── errors.py       — KafkaError -> стабильные имена
│       │   ├── admin.py        — AdminClient: топики, группы, офсеты
│       │   ├── producer.py     — Producer: публикация и delivery reports
│       │   └── consumer.py     — Consumer: poll, seek, commit, direct fetch без группы
│       ├── steps/              — Service Object: бизнес-шаги
│       │   ├── topics.py       — создание и удаление test.* топиков
│       │   ├── publish.py      — публикация событий и дублей
│       │   ├── consume.py      — чтение, дедупликация по event_id, commit
│       │   ├── offsets.py      — lag, reset offsets
│       │   └── access.py       — проверки SASL и ACL
│       ├── data/               — Builder/Factory: тестовые данные
│       │   ├── envelope.py     — EventEnvelope, типы событий
│       │   ├── factories.py    — EventFactory, headers
│       │   ├── credentials.py  — Credentials, загрузка .env
│       │   └── topics.py       — TopicSpec, имена топиков и групп
│       ├── test_publish.py     — T-001–T-009
│       ├── test_consume.py     — T-010–T-018
│       ├── test_offsets_lag.py — T-019–T-025
│       └── test_auth_acl.py    — T-026–T-036
└── e2e/                        — сквозные тесты приложения (позже)
```

Запуск:

```bash
# unit: без внешних сервисов
pytest

# integration: нужна запущенная Redpanda и .env
docker compose up -d
pytest tests/integration -m integration

# только критичный smoke
pytest tests/integration -m "integration and p0"
```

---

## Лицензия

MIT License

Copyright (c) 2026

Permission is hereby granted, free of charge, to any person obtaining a copy
of this software and associated documentation files (the "Software"), to deal
in the Software without restriction, including without limitation the rights
to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
copies of the Software, and to permit persons to whom the Software is
furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in all
copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
SOFTWARE.
