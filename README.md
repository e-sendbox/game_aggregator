# Metacritic Research

## О сервисе

**Деморолик:** [смотреть на RUTUBE](https://rutube.ru/video/557802efc0132548782cf4ef039c896b/)

**Краткое описание:** сервис мониторинга новых релизов игр на Metacritic. Автоматически собирает свежие публикации (карусель New Releases + листинг), обогащает карточки игр (скоры, платформы, даты релиза, видео), собирает отзывы критиков и игроков, анализирует их через LLM (OpenCode Zen Go), ищет и резюмирует летсплеи на YouTube. Управление — через веб-интерфейс в стиле Metacritic, запуск процессов — по расписанию или вручную.

Wibe-code проект: [листинг разработки](https://github.com/e-sendbox/game_aggregator/blob/main/plan/DevPlan.md)

### Ключевые функциональности
- **Сбор новых релизов:** карусель New Releases с главной + листинг `/browse/game/all/all/all-time/new/`, окно выборки настраивается (1–3 дня).
- **Обогащение карточек:** developer, описание, скоры (метаскор/юзерскор, в т.ч. по платформам), дата релиза, видео-трейлер, похожие игры, платформы.
- **Сбор отзывов:** комментарии критиков и игроков по платформам (Playwright, dropdown платформ), дедупликация по хэшу текста.
- **LLM-анализ отзывов:** суммаризация по батчам (игра × тип × платформа) с выжимкой «что хорошо / что плохо / особенности».
- **Летсплеи:** интеллектуальный поиск роликов на YouTube (LLM + yt-dlp), проверка свежести и соответствия игре, скачивание авто-субтитров, LLM-резюме игрового опыта.
- **Статусы ресерчей:** фиксация недообработанных игр (`unsuccess_ids`), их повторная обработка в следующих ресерчах.
- **Веб-морда:** список игр с фильтрами/сортировкой/пагинацией, карточка игры, страница настроек с проверкой соединения LLM/эмбеддингов, колокольчики-уведомления о ресерчах, мониторинг в реальном времени (SSE).
- **Расписание:** автоматический запуск ресерча игр по cron-строке (раз в час), пропуск при занятости процессов.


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

# 5. Накатить схему базы данных (идемпотентно — безопасно вызывать повторно)
python setup_db.py

# 6. (Опционально) Поднять локальный Redpanda для телеметрии.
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
«Брокер недоступен — телеметрия недоступна». `activity.log` и `activity_to_file` deprecated и не
используются; `access.log` и `error.log` остаются техническими логами.

### Архитектура

| Компонент | Технологии |
|---|---|
| Веб-приложение | FastAPI + Uvicorn, Jinja2 (шаблоны), vanilla JS + CSS (стиль Metacritic, тёмная тема) |
| База данных | SQLite (SQLAlchemy 2.x), таблицы: `games`, `researches`, `game_param`, `platform`, `platform_relation`, `comments`, `analyses`, `letsplays`, `researches_letsplay` |
| HTTP-клиент Metacritic | `requests` (UA, таймауты, ретраи, паузы) |
| Парсинг | BeautifulSoup (листинг, карточки, JSON-LD, Nuxt-пайлоад главной) |
| Браузерный сбор отзывов | Playwright (headless Chromium), закрытие cookie-баннера, выбор платформ из dropdown |
| LLM | OpenCode Zen Go (OpenAI-совместимый `/chat/completions`), промпты в `prompts/`, `LLMError`/`CommentError` маски ошибок |
| Эмбеддинги | Jina AI (`/embeddings`, `jina-embeddings-v5-text-small`, 768) |
| YouTube | yt-dlp (поиск, проверка роликов, авто-субтитры) |
| Расписание | собственный крон-парсер (5 полей), фоновый поток в приложении |
| Реал-тайм уведомления | Server-Sent Events (SSE): блокировка кнопок, бейджи колокольчиков, финальный refetch логов |
| Брокер телеметрии | Redpanda в Docker Compose: 6 топиков, 2 партиции, RF=1; при `broker.enabled: true` приложение публикует `telemetry.*` и показывает live-лог через SSE; при выключенном/недоступном брокере в интерфейсе плашка отключения |

### Структура проекта

```
Gtest/
├── main.py                  — точка входа: запуск веб-приложения (uvicorn)
├── setup_db.py              — накатка схемы БД при установке (идемпотентно)
├── docker-compose.yml       — Redpanda (custom image + post_start) + Console/Kafka CLI профили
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
│   ├── DevPlan.md           — полный план разработки (шаги 0–18, критерии успеха)
│   └── DevPlan2.md          — план телеметрии Redpanda (3 этапа)
├── prompts/
│   ├── analyze_batch.txt    — промпт LLM-анализа отзывов
│   ├── letsplay_search.txt  — промпт: сформировать поисковый запрос YouTube
│   ├── letsplay_pick.txt    — промпт: выбрать лучший ролик
│   └── letsplay_summary.txt — промпт: резюме субтитров летсплея
├── src/
│   ├── clients/             — внешние клиенты:
│   │   ├── metacritic.py    —   HTTP-клиент Metacritic (паузы, ретраи)
│   │   ├── llm_client.py    —   клиенты LLM (Zen Go) и эмбеддингов (Jina)
│   │   ├── playwright_client.py — браузерный клиент (отзывы, dropdown)
│   │   ├── ytdlp.py         —   обёртка над yt-dlp
│   │   └── kafka.py         —   KafkaConfig/KafkaClient/KafkaStatus (SASL, health, retry)
│   ├── processors/
│   │   └── site_researcher.py — слой приложения: оркестрация шагов и run/stage-события
│   ├── services/
│   │   ├── researcher_service.py — примитивы сервисов + доменные события
│   │   ├── parser_service.py     — парсеры Metacritic (листинг, карточка, скоры, отзывы, Nuxt)
│   │   ├── events_service.py     — EventEnvelope, каталог событий, роутинг по топикам
│   │   ├── publisher_service.py  — публикация событий в Kafka
│   │   └── consumer_service.py   — фоновый Kafka-консьюмер live-лога, dedup, буфер
│   ├── utils/
│   │   ├── logger.py        — access/error-логи и emit телеметрии; activity.log deprecated
│   │   └── scheduler.py      — cron-парсер и фоновый планировщик
│   ├── db.py                 — методы доступа к БД
│   └── models.py             — SQLAlchemy-модели
├── web/
│   ├── app.py                — FastAPI: роуты, SSE статуса и /api/activity/stream, Kafka-консьюмер
│   ├── templates/            — Jinja2: base, games_list, game_card, settings (статус телеметрии)
│   └── static/               — CSS/JS/иконки (тёмная тема, форматирование LLM-текстов)
└── logs/                     — access.log, error.log (создаются при запуске); activity.log deprecated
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
