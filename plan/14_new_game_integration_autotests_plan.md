# План разработки интеграционных автотестов suite New_game

## 1. Вход и цель

- Скоуп: 60 кейсов Qase suite `New_game` — `T-001–T-060` (`GA/160–219`), включая:
  - `A-01` (`T-001–T-003`, `GA/160–162`);
  - `A-02` (`T-009–T-052` в пределах suite New_game);
  - `A-03` (`T-004–T-007`, `GA/163–166`);
  - `A-04`–`A-10` (`T-035–T-051`, `GA/194–210`);
  - `A-11` (`T-053–T-060`, `GA/212–219`).
- Цель: интеграционные автотесты в `tests/integration/new_game/` по Service Object Pattern: `clients` → `data` → `steps` → тесты.
- Вне объёма:
  - 92 кейса `Kafka_module` / `Producer` / `Consumer` (уже покрыты);
  - изменения production-кода приложения;
  - ручные live-сценарии вне сети.

### Особенности реализации по выводам ревью

- `T-001` — единственный live-тест с реальным Metacritic (маркер `live`, запуск только с `RUN_LIVE=1`), без тяжёлого enrich/comments/LLM.
- `T-002–T-003` — детерминированные тесты API и отдельного процесса через эмулятор и управляемый воркер, без реального Metacritic.
- `T-057` проверяется только в отдельном subprocess-harness: production-код вызывает `os._exit(1)`, in-process тест убил бы pytest.
- Для сценариев недоступности Redis используется отдельный сервис `redis-test` и `RedisFaultProxy` перед реальным Redis; реальный stop/start предварительно проверяется вручную.
- `T-053` и `T-054` требуют injectable `Popen` / barrier; `T-058` — детерминированной нагрузки на SQLite; `T-059` — Playwright и локального ephemeral-сервера приложения.

## 2. Дерево файлов с правками

```text
pytest.ini                                      # [EDIT] маркеры new_game, live
docker-compose.test.yml                         # [EDIT] отдельный сервис redis-test на своём порту

tests/integration/new_game/
├── conftest.py                                 # [NEW] фикстуры:
│                                               #   redis_test_url, redis_admin, clean_redis
│                                               #   redis_fault_proxy, redis_gate, redis_service
│                                               #   emulator_server, emulator, emulator_gate
│                                               #   temp_db, new_game_config, make_new_game_config
│                                               #   external_stubs (Playwright/LLM/embedding/yt-dlp)
│                                               #   researcher_service, site_researcher
│                                               #   api_client, worker_runner, worker_process, ui_browser
├── clients/
│   ├── __init__.py                             # [NEW]
│   ├── metacritic_emulator.py                  # [NEW] HTTP-эмулятор: carousel/listing/card, статусы, таймауты, задержки, reset сценария
│   ├── redis_admin.py                          # [NEW] реальный Redis: очистка test DB, чтение ключей/stream, ожидание записей/TTL, проверка отсутствия мусора
│   ├── redis_fault_proxy.py                    # [NEW] RESP/TCP-прокси перед реальным Redis: падение N попыток XADD/команд, gate, восстановление
│   ├── db_reader.py                            # [NEW] чтение SQLite: Research, Game, CollectRun, CollectError, Comment, Analysis
│   ├── api_client.py                           # [NEW] FastAPI TestClient/HTTP-клиент, injectable Popen/barrier для T-053/T-054
│   ├── worker_runner.py                        # [NEW] запуск воркера в subprocess, ожидание exit, kill, сбор returncode/stderr
│   ├── worker_entry.py                         # [NEW] тестовый entrypoint воркера: короткие TTL, управляемый renew для T-057/T-060, stub-режим
│   └── ui_browser.py                           # [NEW] Playwright + локальный ephemeral-сервер приложения для T-059
├── data/
│   ├── __init__.py                             # [NEW]
│   ├── config_factory.py                       # [NEW] конфиг: SQLite tmp, Redis test DB/stream, URL эмулятора, короткие таймауты/TTL, schedule off
│   ├── pages.py                                # [NEW] генераторы HTML листинга/карусели/Nuxt payload и битых вариантов
│   ├── records.py                              # [NEW] page-записи, ожидаемые payload, ошибки parse_errors, заготовки Research/Game
│   └── expected.py                             # [NEW] ожидаемые счётчики, структуры итогов, отсутствие маркеров/state hash
├── steps/
│   ├── __init__.py                             # [NEW]
│   ├── emulator_steps.py                       # [NEW] сценарии ответов, задержки, HTTP-коды, gate, счётчики запросов
│   ├── collect_steps.py                        # [NEW] вызовы collect_to_redis / research_new_game / research_upd_game, проверка итога/исключения
│   ├── redis_steps.py                          # [NEW] page-записи, TTL, отсутствие research:run:{run_id}, collect.completed/failed, очистка
│   ├── api_steps.py                            # [NEW] POST /api/run, GET active, 200/409/500, проверка команды/Popen/PID
│   ├── worker_steps.py                         # [NEW] ожидание/убийство процесса, код возврата, очистка записи, инъекция heartbeat-сбоя
│   ├── db_steps.py                             # [NEW] Research/day ids/CollectRun/CollectError/дедупликация slug
│   └── ui_steps.py                             # [NEW] переставленные ответы/ошибки /api/run/active, проверка кнопок
├── test_a01_run.py                             # [NEW] T-001 (live) и T-002–T-003 (API + управляемый subprocess)
├── test_a03_windows.py                         # [NEW] T-004–T-007 (GA/163–166): окно days_back, пустая страница, max_pages
├── test_a02_listing.py                         # [NEW] T-009–T-018 (GA/168–177): парсинг карточек, optional-поля, ошибки, смешанная/битая страница
├── test_a02_carousel.py                        # [NEW] T-019–T-024, T-047 (GA/178–183, 206): карусель, Nuxt, ошибки, optional-поля
├── test_a02_collect_errors.py                  # [NEW] T-025–T-034 (GA/184–193): сеть/HTTP/пустые/битые страницы, остановка пайплайна
├── test_a02_records.py                         # [NEW] T-043–T-046, T-052 (GA/202–205, 211): структура записей, итог, error/parse_errors, отсутствие маркеров/state hash
├── test_a05_redis_faults.py                    # [NEW] T-035, T-036, T-039 (GA/194, 195, 198): сбои XADD через redis_fault_proxy
├── test_a04_a06_redis_down.py                  # [NEW] T-037, T-038 (GA/196, 197): реальный redis-test остановлен, API 500, worker/cleanup
├── test_a07_kill_restart.py                    # [NEW] T-040–T-042 (GA/199–201): kill после части страниц, TTL, 409, повторный запуск
├── test_a09_worker.py                          # [NEW] T-008, T-048–T-051 (GA/167, 207–210): дубли/дедуп, накопленные страницы, ошибка регистрации, exit 1
└── test_a11_lock_ui_db.py                      # [NEW] T-053–T-060 (GA/212–219): гонка API/scheduler, сбой до PID, stale renew/delete, падение heartbeat, параллельный SQLite, UI, задержка heartbeat > TTL
```

### Состав фикстур в `conftest.py`

- `redis_test_url` — URL отдельной тестовой БД/сервиса `redis-test`.
- `redis_admin` — обёртка над реальным Redis; `clean_redis` очищает test DB до/после теста.
- `redis_fault_proxy` / `redis_gate` — управляемые ошибки XADD/команд и удержание запроса для сценариев `T-035–T-040`.
- `redis_service` — управление реальным контейнером `redis-test` (stop/start) для `T-037/T-038`.
- `emulator_server` / `emulator` / `emulator_gate` — локальный HTTP-эмулятор Metacritic, сценарии ответов и синхронизация для kill после части страниц.
- `temp_db` — временная SQLite с `WAL` и `busy_timeout`; удаление после теста.
- `new_game_config` / `make_new_game_config` — конфиг с эмулятором, test Redis, временной БД, короткими TTL/таймаутами.
- `external_stubs` — подмена Playwright/LLM/embedding/yt-dlp для детерминированных тестов.
- `researcher_service` / `site_researcher` — реальные сервисы с тестовым конфигом.
- `api_client` — FastAPI-клиент с изолированными `_run_registry`/`_web_context`; поддерживает injectable `Popen` и barrier.
- `worker_runner` / `worker_process` — subprocess-запуск воркера, ожидание/kill/returncode; `worker_entry` для коротких TTL и инъекции heartbeat-сбоев.
- `ui_browser` — Playwright-браузер и локальный ephemeral-сервер приложения с перехватом `/api/run/active`.

## 3. Порядок работ

1. Добавить маркеры `new_game`, `live` в `pytest.ini`.
2. Добавить сервис `redis-test` в `docker-compose.test.yml`.
3. Реально проверить переход недоступности Redis: остановить `redis-test`, убедиться в ошибке подключения, запустить обратно, убедиться в восстановлении. Только после этого писать тесты `T-035–T-039`.
4. Реализовать `clients`: `MetacriticEmulator`, `RedisAdmin`, `RedisFaultProxy`, `DbReader`, `ApiClient`, `WorkerRunner`, `worker_entry`, `UiBrowser`.
5. Реализовать `data`: фабрику конфига, генераторы HTML/карточек/ошибок, ожидаемые структуры page-записей и итогов.
6. Поднять `conftest.py`: фикстуры Redis, эмулятора, SQLite, конфига, внешних stub-клиентов, API, воркера, UI; автозачистка Redis/процессов.
7. Реализовать `steps` без ассертов; ассерты оставить в тестах.
8. Написать тесты в порядке:
   - `A-03` (`T-004–T-007`) — окна, пагинация, max_pages;
   - `A-02` (`T-009–T-034`, `T-043–T-047`, `T-052`) — парсинг, карусель, ошибки сбора, записи, итоги;
   - `A-09` (`T-008`, `T-048–T-051`) — worker, накопленные страницы, ошибка регистрации, фатальный exit 1;
   - `A-05/A-04/A-06` (`T-035–T-039`) — сбои Redis и отключение после части страниц;
   - `A-07/A-08` (`T-040–T-042`) — kill, TTL, 409, повторный запуск;
   - `A-11` (`T-053–T-060`) — блокировки, гонки, heartbeat, SQLite-конкуренция, UI;
   - `A-01` (`T-001–T-003`) — live-сбор `T-001` и API/процесс `T-002–T-003`.
9. Для `T-057` запускать `worker_entry` в subprocess с инъекцией исключения в heartbeat: ожидать exit code 1 и запись в `error.log`. Для `T-060` — отдельный управляемый сценарий с коротким TTL и задержкой `renew`.
10. Для `T-054` использовать injectable `Popen` с уже завершённым процессом. Для `T-053` — barrier и управляемый `Popen`. Для `T-058` — детерминированный writer-поток с реальными DB-вызовами и HTTP-чтением/записью веба.
11. После зелёного прогона проверить отсутствие мусора в Redis, SQLite и процессах.

## 4. Проверка

- Точечно:
  - `.venv/bin/python -m pytest tests/integration/new_game/test_a03_windows.py tests/integration/new_game/test_a02_listing.py tests/integration/new_game/test_a02_carousel.py tests/integration/new_game/test_a02_collect_errors.py tests/integration/new_game/test_a02_records.py -q`
  - `.venv/bin/python -m pytest tests/integration/new_game/test_a05_redis_faults.py tests/integration/new_game/test_a04_a06_redis_down.py tests/integration/new_game/test_a07_kill_restart.py -q`
  - `.venv/bin/python -m pytest tests/integration/new_game/test_a09_worker.py tests/integration/new_game/test_a11_lock_ui_db.py -q`
- Полный детерминированный прогон:
  `.venv/bin/python -m pytest tests/integration/new_game -m "not live" -q`
- Live-проверка:
  `RUN_LIVE=1 .venv/bin/python -m pytest tests/integration/new_game/test_a01_run.py -m live -q`
- После прогона проверить:
  - в Redis test DB нет `research:run`, `research:collect`, `research:run:*`;
  - нет живых процессов `research_worker`;
  - временные SQLite удалены;
  - тесты `T-040–T-042` и `T-052` проверяют истечение TTL, отсутствие маркеров `collect.completed`/`collect.failed` и state hash.

## 5. Риски и открытые вопросы

- `T-001` требует сеть и реальный Metacritic; в обычном прогоне исключается маркером `live` и запускается только с `RUN_LIVE=1`.
- `T-035/T-036/T-038/T-039` требуют последовательного запуска и отдельного `redis-test`; реальный stop/start проверяется предварительно вручную.
- `T-058` требует аккуратных задержек, чтобы конкуренция SQLite была реальной, но тест не стал долгим.
- `T-059` требует установленного Chromium для Playwright и локального ephemeral-сервера приложения.
- Для `T-057/T-060` тестовый `worker_entry` не должен менять production-код приложения; все инъекции только в тестовом harness.
