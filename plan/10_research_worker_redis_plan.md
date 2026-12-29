# План: отдельный процесс ресерча и Redis-запись запуска

## 1. Redis-запись о запуске

- Храним один ключ `research:run`.
- Значение ключа — JSON с полями `pid`, `type`, `expires_at`.
- Поле `type` принимает два значения: `research` и `letsplay`.
- Поле `reset` не хранится в `type`; это флаг запуска процесса `research`.
- `expires_at` хранится как Unix-время в секундах с плавающей точкой.
- TTL ключа — 35 секунд.
- Активным считаем запуск, у которого ключ существует и `expires_at` больше текущего времени.
- Захват ключа выполняем атомарно через `SET research:run <json> NX EX 35`.
- При захвате записываем `pid = null`, `type` и `expires_at = now + 35`.
- После запуска дочернего процесса записываем в ключ `pid` дочернего процесса и обновляем `expires_at = now + 35`.
- При ошибке `Popen` удаляем ключ.
- При ошибке записи PID после успешного `Popen` завершаем дочерний процесс и удаляем ключ.
- Создаём класс `RunRegistry` в `src/services/run_registry.py`.
- `RunRegistry` содержит методы чтения активной записи, атомарного захвата, записи PID, продления и удаления записи.

## 2. Отдельный процесс ресерча

- Создаём точку входа `research_worker.py` в корне проекта рядом с `main.py`.
- Запускаем воркер командой через `sys.executable -m research_worker`.
- Для обычного ресерча передаём аргументы `--type research --trigger <trigger>`.
- Для ресерча со сбросом передаём аргументы `--type research --trigger <trigger> --reset`.
- Для летсплеев передаём аргументы `--type letsplay --trigger принудительно --game-ids '<json-массив>'`.
- Параметр `--game-ids` обязателен для `type=letsplay` и содержит непустой JSON-массив целых положительных ID игр.
- Воркер отклоняет запуск `type=letsplay` без `--game-ids` и завершается с ненулевым кодом.
- Для `type=research` параметр `--game-ids` не передаётся.
- Воркер создаёт `SiteResearcher` внутри своего процесса.
- Воркер эмитит событие `run.requested` перед выполнением работы.
- Для `type=research` воркер выполняет `research_new_game`, затем `research_upd_game`.
- При флаге `--reset` воркер перед `research_new_game` выполняет `reset_today_researches`.
- Для `type=letsplay` воркер выполняет `research_letsplay` с переданным списком `game_ids`.
- Воркер завершает работу и выходит из процесса сразу после окончания ресерча.
- Успешное завершение — код выхода 0.
- Ошибка ресерча — код выхода 1 и запись ошибки в `error.log`.

## 3. Heartbeat

- Воркер запускает daemon-поток heartbeat перед началом ресерча.
- Каждые 30 секунд heartbeat читает запись `research:run`.
- При совпадении `pid` записи с `pid` воркера и живом основном потоке ресерча heartbeat записывает `expires_at = now + 35` и обновляет TTL ключа до 35 секунд.
- При отсутствии записи или несовпадении `pid` heartbeat прекращает продление и завершает цикл.
- Heartbeat не создаёт запись заново и не перезаписывает запись с чужим `pid`.
- В `finally` воркер читает запись и удаляет её при совпадении `pid` записи с `pid` воркера.
- При завершении процесса heartbeat-поток исчезает вместе с процессом.
- При жёстком убийстве воркера запись истекает по TTL за 35 секунд.

## 4. Запуск из веб-приложения

- `POST /api/run` принимает JSON с необязательным полем `reset: bool`.
- `POST /api/run` с пустым телом или `{"reset": false}` запускает `type=research` без флага `--reset`.
- `POST /api/run` с `{"reset": true}` запускает `type=research` с флагом `--reset`.
- `POST /api/letsplay/run` требует непустой JSON-массив `game_ids`.
- `POST /api/letsplay/run` с пустым или отсутствующим `game_ids` возвращает HTTP 400 и не проверяет Redis.
- Запуск ресерча из `api_run`, запуск летсплеев из `api_letsplay_run` и запуск по расписанию используют общую функцию запуска процесса.
- Общая функция запуска читает запись `research:run`.
- При активной записи общая функция запуска не запускает второй процесс.
- При отсутствии активной записи общая функция запуска занимает ключ, запускает воркер через `subprocess.Popen`, записывает PID воркера в Redis и возвращает результат.
- После `Popen` веб-приложение запускает служебный поток с `proc.wait()` для получения кода возврата и исключения зомби-процесса.
- `POST /api/run` при успешном запуске возвращает HTTP 200 и JSON с `pid` и `type: "research"`.
- `POST /api/run` при активной записи возвращает HTTP 409 и JSON `{}`.
- `POST /api/run` при ошибке запуска возвращает HTTP 500 и JSON `{}`.
- `POST /api/letsplay/run` при успешном запуске возвращает HTTP 200 и JSON с `pid` и `type: "letsplay"`.
- `POST /api/letsplay/run` при активной записи возвращает HTTP 409 и JSON `{}`.
- `POST /api/letsplay/run` при ошибке запуска возвращает HTTP 500 и JSON `{}`.
- `GET /api/run/active` читает ключ `research:run` из Redis и возвращает JSON `{"pid": <pid|null>, "type": <type|null>, "expires_at": <number|null>, "now": <текущее Unix-время>}`.
- `GET /api/run/active` возвращает `null` в `pid`, `type` и `expires_at` при отсутствии ключа или истёкшем `expires_at`.
- `_scheduled_run` при активной записи пишет в лог строку `schedule skip: active pid=<pid> type=<type>`, эмитит событие `run.skipped` с данными `{"reason": "active", "pid": <pid>, "type": <type>}` и не запускает процесс.
- `_scheduled_run` при отсутствии активной записи запускает воркер с триггером `по расписанию`.
- Синхронный вызов `reset_today_researches` из `api_run` удаляется.

## 5. Удаление старого алгоритма и статусов

- Удаляем из `web/app.py` переменные `_run_lock` и `_current_run`.
- Удаляем из `web/app.py` функции `_claim_run`, `_release_run`, `_set_current_run`.
- Удаляем из `web/app.py` функции `_run_all_steps` и `_run_letsplay`.
- Удаляем из `web/app.py` маршрут `GET /api/run/status`.
- Удаляем из `web/app.py` маршрут `GET /api/events`.
- Удаляем из `web/app.py` объект `broadcaster` и привязку `broadcaster.bind_loop` в `lifespan`; класс `EventBroadcaster` оставляем для `activity_broadcaster`.
- Удаляем из ответов, логов и событий поля `busy` и `process`.
- Удаляем из `web/app.py` упоминания режима `check` в описании и обработке `/api/run`.
- Удаляем из `web/static/js/app.js` функцию `fetchRunStatus` и функцию `initRunEvents`.
- Удаляем из `web/static/js/app.js` использование `EventSource('/api/events')` и полей `busy`, `process`, `status`.
- Возвращаем в `web/static/js/app.js` функцию `setRunButtonsLocked(locked, type)` для блокировки и разблокировки кнопок запуска.
- Добавляем в `web/static/js/app.js` функцию `refreshRunLock`, читающую `GET /api/run/active`.
- При загрузке страницы, после успешного HTTP 200 от `/api/run` и `/api/letsplay/run` и после HTTP 409 вызываем `refreshRunLock`.
- `refreshRunLock` блокирует кнопки через `setRunButtonsLocked(true, type)`, если `expires_at > now`.
- `refreshRunLock` разблокирует кнопки через `setRunButtonsLocked(false)`, если ключа нет или `expires_at <= now`.
- При активной записи `refreshRunLock` устанавливает таймер на `(expires_at - now) * 1000` миллисекунд.
- По срабатыванию таймера `refreshRunLock` повторно читает `/api/run/active`: при новом `expires_at` кнопки остаются заблокированными и таймер ставится на новое время, при истёкшей или отсутствующей записи кнопки разблокируются.
- Кнопки разблокируются по `expires_at` без SSE и без отдельного опроса с фиксированным интервалом.
- Повторный запуск во время активного процесса получает HTTP 409.
- В `web/templates/base.html` меняем значение radio обычного запуска с `check` на `research`.
- В `web/static/js/app.js` формируем тело `/api/run`: `{}` для обычного запуска и `{"reset": true}` для сброса.
- В `web/static/js/app.js` обрабатываем ответы `/api/run` и `/api/letsplay/run` по HTTP-кодам 200, 400, 409 и 500.
- Оставляем `activity_broadcaster` и `/api/activity/stream` для live-лога активности через Kafka.
- Оставляем `SiteResearcher` в веб-процессе для чтения БД и UI-запросов.

## 6. Тесты и проверка

- Добавляем unit-тесты `RunRegistry`: активная запись по `expires_at`, протухшая запись неактивна, `SET NX` не пропускает второй захват, продление обновляет `expires_at`, удаление срабатывает только при совпадении `pid`.
- Переписываем `tests/unit/agent/test_web_run_api.py` под запуск через `subprocess.Popen` и `RunRegistry`.
- Тестируем в API: первый вызов запускает один воркер, повторный вызов при активной записи воркер не запускает и возвращает HTTP 409, ошибка `Popen` удаляет запись и возвращает HTTP 500, ошибка записи PID завершает воркер и удаляет запись, `reset: true` передаёт `--reset`, `game_ids` для летсплеев передаётся в `--game-ids`, пустой `game_ids` возвращает HTTP 400, расписание пропускает запуск при активной записи.
- Тестируем `GET /api/run/active`: возвращает `pid`, `type`, `expires_at` и `now` при активной записи; возвращает `null` в полях записи при отсутствии ключа и при истёкшем `expires_at`.
- Проверяем в интерфейсе: при активной записи кнопки блокируются по `expires_at`, после продления heartbeat блокировка сохраняется на новый `expires_at`, после истечения записи кнопки разблокируются без перезагрузки страницы.
- Добавляем тесты воркера: выбор `research`/`letsplay`, вызов `reset_today_researches` при `--reset`, продление heartbeat, удаление своей записи в `finally`, ненулевой код выхода при ошибке.
- Удаляем тесты старого алгоритма на `_run_lock`, `_current_run`, `/api/run/status` и SSE статусов.
- Прогоняем `pytest tests/unit`.
- Проверяем вручную: в покое в `ps` только веб-процесс; во время ресерча появляется отдельный процесс с PID из Redis; после завершения процесс исчезает и запись `research:run` удаляется; после `kill -9` воркера запись исчезает за 35 секунд.
- Обновляем Qase-кейсы 161, 162, 210 и локальные CSV каталога, целей и датасетов под новую механику без `busy`, `process` и `check`.

## 7. Состав изменений в файловом дереве

```text
game_aggregator/
├── research_worker.py                         [NEW] точка входа отдельного процесса ресерча
├── README.md                                  [MODIFY] описание новой точки входа и удаление старых SSE-статусов
├── src/
│   ├── clients/redis.py                       [БЕЗ ИЗМЕНЕНИЙ] используется существующий Redis-клиент и RedisConfig
│   ├── processors/site_researcher.py          [БЕЗ ИЗМЕНЕНИЙ] воркер вызывает существующие методы
│   └── services/
│       └── run_registry.py                    [NEW] RunRegistry для ключа research:run
├── web/
│   ├── app.py                                 [MODIFY] запуск воркера через Popen, /api/run/active, удаление старого lock/status/SSE
│   ├── templates/base.html                    [MODIFY] radio обычного запуска: check → research
│   └── static/js/app.js                       [MODIFY] удаление SSE-статусов, возврат setRunButtonsLocked, refreshRunLock по expires_at
└── tests/
    └── unit/
        └── agent/
            ├── conftest.py                    [MODIFY] FakeRedisClient: операции GET/SET NX EX/DEL/EXPIRE для RunRegistry
            ├── test_run_registry.py           [NEW] тесты активной записи, захвата, продления, удаления
            ├── test_research_worker.py        [NEW] тесты режимов воркера, heartbeat, finally-очистки
            ├── test_web_run_api.py            [REWRITE] тесты Popen, 409/400/500, reset, game_ids, расписания
            └── test_web_templates.py          [MODIFY] проверка radio research вместо check
```

Детально по изменяемым файлам:

- `research_worker.py` — разбор аргументов `--type`, `--trigger`, `--reset`, `--game-ids`; создание `SiteResearcher`; эмит `run.requested`; выполнение `research_new_game` + `research_upd_game` или `research_letsplay`; запуск heartbeat-потока; удаление своей записи в `finally`; коды выхода 0/1.
- `src/services/run_registry.py` — работа с ключом `research:run`: чтение активной записи по `expires_at`, захват через `SET NX EX 35`, запись `pid`, продление `expires_at` и TTL, удаление только записи со своим `pid`.
- `web/app.py` — удалить `_run_lock`, `_current_run`, `_claim_run`, `_release_run`, `_set_current_run`, `_run_all_steps`, `_run_letsplay`; удалить маршруты `/api/run/status` и `/api/events`; удалить экземпляр `broadcaster` и `broadcaster.bind_loop`; оставить класс `EventBroadcaster` и `activity_broadcaster` для `/api/activity/stream`; добавить общую функцию запуска воркера через `subprocess.Popen` и поток `proc.wait()`; перевести `/api/run`, `/api/letsplay/run` и `_scheduled_run` на `RunRegistry`; добавить `GET /api/run/active` с полями `pid`, `type`, `expires_at`, `now`; убрать `busy`, `process`, `check` и синхронный `reset_today_researches` из `api_run`.
- `web/templates/base.html` — значение radio обычного запуска заменить с `check` на `research`.
- `web/static/js/app.js` — удалить `initRunEvents`, `fetchRunStatus`, `EventSource('/api/events')` и поля `busy`, `process`, `status`; вернуть `setRunButtonsLocked(locked, type)`; добавить `refreshRunLock` с чтением `/api/run/active` и таймером на `expires_at - now`; отправлять `{}` или `{"reset": true}` в `/api/run`; обрабатывать ответы 200/400/409/500.
- `tests/unit/agent/conftest.py` — расширить `FakeRedisClient` операциями для `research:run`.
- `tests/unit/agent/test_web_run_api.py` — переписать старые тесты `_run_lock` под `RunRegistry` и `subprocess.Popen`.
- `tests/unit/agent/test_web_templates.py` — проверять новое значение radio и отсутствие старого `check`.
- `README.md` — обновить структуру проекта: добавить `research_worker.py`, `src/services/run_registry.py`, убрать упоминание SSE статусов у `web/app.py`.

Без изменений остаются:

- `main.py`, `setup_db.py`, `requirements.txt`, `docker-compose.yml`, `config.example.yaml`, `config.yaml`;
- `src/clients/redis.py`, `src/processors/site_researcher.py`, `src/services/events_service.py`;
- `plan/10_research_worker_redis_plan.md` — исходный план, не код.

Вне файлового дерева репозитория:

- Qase-проект `GA`: кейсы `161`, `162`, `210`;
- синхронизация CSV: `tests/_test_environment/test_catalog/test_cases_2026-12-20_155353.csv`, а также внешние `goals.csv`, `datasets.csv` и исходный `test_cases_2026-12-20_155353.csv` в `sfdpo_test-design_mcp/data`.
