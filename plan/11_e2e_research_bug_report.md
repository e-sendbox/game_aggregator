# E2E-проверка полного ресерча — баг-репорт и журнал

Дата старта: 2026-12-28 (локальное время сервера).
Правило проверки: код не изменяется; фиксируем только наблюдаемое поведение, логи, состояние БД, Redis, Kafka и окружения.

## Исходное состояние перед запуском

- `config.yaml`: `schedule.enabled=true`, `schedule.cron="0 * * * *"`; секция `broker` отсутствует → Kafka в приложении выключена текущей конфигурацией.
- Redis: `PONG`, ключей `research:*` нет.
- Redpanda: cluster health Healthy.
- SQLite до запуска: games=223, researches=12, collect_runs=1, collect_errors=4, game_param=223, comments=270, analyses=608, letsplays=0, researches_letsplay=0.
- Последний ресерч: id=12, `ended_at` заполнен; дата 2026-12-17.
- `ZEN_API_KEY` и `JINA_API_KEY` присутствуют в окружении.
- Бэкап БД и логов: `/tmp/opencode/metacritic.db.before_e2e`, `/tmp/opencode/access.before_e2e.log`, `/tmp/opencode/error.before_e2e.log`.

## Находки

### BUG-01. Запись research:run исчезает при живом воркере — heartbeat не успевает продлить первый раз

- Время обнаружения: 2026-12-28 22:54:45 MSK (19:54:45 UTC).
- Симптом: процесс `research_worker` с PID 627052 жив и продолжает ресерч, но ключа `research:run` в Redis нет (`GET` пусто, `TTL=-2`), `/api/run/active` возвращает `{"pid":null,"type":null,"expires_at":null,...}`.
- Доказательства:
  - `POST /api/run` в 22:49:07 MSK вернул `{"pid":627052,"type":"research"}` и запись с `expires_at=22:49:40 MSK`.
  - Процесс воркера стартовал в 22:49:16 MSK; к 22:55 в процессе остался только основной поток (`/proc/627052/task` — 1 поток), heartbeat-поток завершился.
  - В логах ресерч продолжается: `research_new_game enrich finished: research_id=13 games=60 elapsed=146.0s`, затем `collect_comments` по игре `hollow-knight-silksong-sea-of-sorrow`.
- Предполагаемая причина: первый тик heartbeat через 30 секунд после старта воркера приходит уже после истечения 35-секундного TTL записи; `renew` видит отсутствие ключа и завершает цикл. Запас TTL 5 секунд меньше задержки старта процесса/потока.
- Последствия: UI разблокирует кнопки, планировщик в 23:00 может запустить второй ресерч поверх живого первого; повторный ручной запуск также не будет отклонён.
- Подтверждение последствия (2026-12-28 20:00 UTC / 23:00 MSK): в 20:00:19 UTC планировщик написал `schedule run: started`, в 20:00:31 UTC стартовал второй `research_new_game` (`run-20261228T200031-74f26c3f`), создан и завершён `Research id=14` (`started_at=20:00:31.627060`, `ended_at=20:00:36.824204`), пока первый воркер PID 627052 продолжал собирать комментарии для `Research id=13` (`meltexe` в 20:00:12/20:00:34 UTC). Два ресерча работали одновременно; второй завершился за 5 секунд, потому что новых игр/работы для него не оказалось. К моменту проверки 23:04 MSK остался только первый воркер PID 627052.

### BUG-02. IntegrityError при сохранении комментариев с одинаковой цитатой в одном ответе

- Время: 2026-12-28 19:52:32 UTC (22:52:32 MSK).
- Симптом: `collect_comments game=hollow-knight-silksong-sea-of-sorrow platform=PlayStation 5 type=user: (sqlite3.IntegrityError) UNIQUE constraint failed: comments.game_id, comments.type, comments.quote_hash`.
- Доказательства: в `logs/error.log` запись от 19:52:32 UTC с параметрами `(236, 'user', 4, 'Ste2010', ..., '[SPOILER ALERT: This review contains spoilers.]', 'ba08b9b128901767bb0a4a2862a36fe1', ...)`.
- Предполагаемая причина: `_save_new_comments` проверяет хэши только по уже сохранённым в БД комментариям и не учитывает дубликаты цитат внутри одной порции `reviews`; второй такой же отзыв в том же батче нарушает UNIQUE-ограничение. Транзакция откатывается целиком, новые комментарии платформы теряются.
- Последствия: потеря комментариев платформы за запуск, лишняя ошибка в error.log, неполный LLM-анализ.

### BUG-03. Таймаут Playwright на чтении карточек отзывов

- Время: 2026-12-28 19:53:50 UTC (22:53:50 MSK).
- Симптом: `collect_comments game=hollow-knight-silksong-sea-of-sorrow platform=Xbox Series X type=user: Locator.evaluate: Timeout 30000ms exceeded. waiting for locator("[data-testid=\"review-card\"]").nth(2)`.
- Последствия: комментарии Xbox Series X для игры не собраны; ошибка записана в error.log, без retry.

### BUG-04. Планировщик запустил второй ресерч поверх живого первого

- Время: 2026-12-28 20:00:19–20:00:36 UTC (23:00:19–23:00:36 MSK).
- Симптом: при живом воркере PID 627052, который продолжал `collect_comments` для `Research id=13`, планировщик в 20:00:19 UTC записал `schedule run: started` и запустил второй ресерч; в 20:00:31 UTC стартовал `research_new_game` с `run_id=run-20261228T200031-74f26c3f` и создал `Research id=14`.
- Доказательства: `Research id=14` (`started_at=2026-12-28 20:00:31.627060`, `ended_at=2026-12-28 20:00:36.824204`), `collect_runs` содержит `run-20261228T200031-74f26c3f`, в `access.log` одновременно шли `collect_comments` первого воркера (`meltexe`) и `research_new_game`/`research_upd_game` второго. Второй ресерч завершился за 5 секунд с `new_in_db=0`, `new_research=0`, `scores_rest=0`.
- Причина: прямое следствие BUG-01 — `research:run` отсутствовал, поэтому планировщик не увидел активный запуск и не пропустил его.
- Последствия: параллельная работа двух процессов ресерча, лишний `Research`/`CollectRun`/`CollectError` за день, риск конфликтов SQLite и повторной обработки данных.

## Остановка теста

- Время остановки: 2026-12-28 23:06 MSK.
- Веб-процесс PID 627001 и воркер PID 627052 остановлены; automation промежуточных отчётов удалена.
- Состояние БД на момент остановки: `games=283`, `comments=323`, `analyses=610`, `researches=14` (из них `Research id=13` с `ended_at=NULL`, `Research id=14` завершён).
- Бэкап БД до теста: `/tmp/opencode/metacritic.db.before_e2e`; бэкапы логов: `/tmp/opencode/access.before_e2e.log`, `/tmp/opencode/error.before_e2e.log`.

## План правок по BUG-01 (согласовано)

### Параметры и конфиг

- В `config.example.yaml` и `config.yaml` в секцию `redis` добавить `run_initial_ttl_seconds: 60.0`.
- В `src/clients/redis.py` в `RedisConfig` добавить поле `run_initial_ttl_seconds: float = 60.0` и чтение `raw.get("run_initial_ttl_seconds", 60.0)` в `from_app_config`.
- Рабочий TTL — 30 секунд, интервал heartbeat — 15 секунд; отдельные ключи конфига для них не добавляются.

### `src/services/run_registry.py`

- Разделить TTL: стартовый `initial_ttl_seconds` (из `RedisConfig.run_initial_ttl_seconds`, по умолчанию 60) и рабочий `ttl_seconds` (по умолчанию 30). Хранить отдельные `EX`-значения для обоих TTL.
- `claim`: `pid=null`, `type`, `expires_at = now + initial_ttl_seconds`, Redis `SET ... NX EX 60`.
- `set_pid`: записывать `pid`, `type`, `expires_at = now + initial_ttl_seconds`, Redis `SET ... EX 60` (не 30/35).
- `renew`: при совпадении `pid`/`type` писать `expires_at = now + ttl_seconds` (30) и `SET ... EX 30`.
- `renew` и `delete` выполнять атомарно с проверкой `pid`/`type` в Redis (Lua-скрипт или WATCH/MULTI с проверкой владельца), чтобы старый процесс не мог продлить/удалить запись нового.
- `get_active` оставить без изменения: активен ключ с `expires_at > now`.

### `research_worker.py`

- `HEARTBEAT_INTERVAL_SECONDS = 15.0`.
- В `_heartbeat_loop` первый `renew` выполнять сразу при старте потока, до первого `stop_event.wait(15)`.
- При `renew == False` (запись отсутствует или чужой `pid`) выставлять `lost_event` и завершать поток.
- При исключении Redis (таймаут/сеть) не выходить из heartbeat молча: повторять попытку через 5 секунд, пока запись не продлена или не получен `False`/не остановлен процесс.
- `_start_heartbeat` возвращает `stop_event`, `lost_event`, поток.
- В `run_worker` проверять `lost_event` перед началом ресерча и между крупными шагами `research_new_game`/`research_upd_game`; при потере блокировки завершать ресерч с ошибкой в `error.log` и кодом 1, не продолжая работу без владения записью.
- В `finally` останавливать heartbeat, дожидаться потока и атомарно удалять свою запись по `pid`.

### `web/static/js/app.js`

- В `refreshRunLock` ограничить таймер перепроверки 30 секундами: `Math.min(30000, Math.max(0, (data.expires_at - data.now) * 1000))`. Стартовые 60 секунд не должны держать кнопки дольше 30 секунд после быстрого завершения; в рабочем режиме TTL 30 секунд совпадает с этим интервалом.

### Тесты

- `tests/unit/agent/test_run_registry.py`: `claim` и `set_pid` дают `expires_at = now + 60` и TTL 60; `renew` даёт `expires_at = now + 30` и TTL 30; проверить переопределение `initial_ttl_seconds`; тесты атомарного продления/удаления по PID/type.
- `tests/unit/agent/test_research_worker.py`: немедленный первый `renew`, интервал 15 секунд, повтор при временной ошибке Redis, установка `lost_event` при пропаже/чужом PID и прекращение ресерча воркером.
- `tests/unit/agent/test_redis_client.py`: дефолт и чтение `redis.run_initial_ttl_seconds`.
- `tests/unit/agent/test_web_run_api.py`: проверить, что запись после запуска имеет стартовый `expires_at` около now+60.
- Расширить `FakeRedisClient` под выбранный атомарный примитив.

## Текст правок Qase-кейсов (проект GA, не применять до согласования)

### GA/161 (T-002)

Заменить `steps[0].expected_result` на:

`POST /api/run с пустым телом или {"reset": false} занимает ключ research:run (SET NX EX 60) со значением pid=null, type=research, expires_at=now+60, запускает отдельный процесс python -m research_worker --type research --trigger принудительно, записывает PID процесса и expires_at=now+60 (стартовый TTL 60) и возвращает HTTP 200 JSON с pid и type=research
GET /api/run/active возвращает pid, type, expires_at и now; воркер эмитит run.requested, выполняет research_new_game, затем research_upd_game; heartbeat запускается сразу, первый renew выполняется немедленно и переводит запись на рабочий TTL 30 (expires_at=now+30, TTL 30), далее heartbeat продлевает запись каждые 15 секунд на expires_at=now+30 и TTL 30; при пропаже записи или чужом pid heartbeat сигналит воркеру, воркер прекращает ресерч с ошибкой в error.log; в finally воркер удаляет свою запись research:run при совпадении pid и завершается
После завершения процесс исчезает, запись research:run удаляется, GET /api/run/active возвращает null в pid, type и expires_at; POST /api/run с {"reset": true} передаёт процессу --reset, и воркер перед research_new_game вызывает reset_today_researches`

Заменить `steps[0].data` на:

`API: POST /api/run -> HTTP 200 {pid, type: research}; ключ research:run содержит pid, type, expires_at (стартовый TTL 60), после немедленного первого renew — рабочий TTL 30, дальнейшее продление каждые 15 секунд; GET /api/run/active -> pid, type, expires_at, now; отдельный процесс research_worker с PID из Redis; вызовы research_new_game и research_upd_game; heartbeat продлевает expires_at и TTL; finally удаляет запись; POST /api/run {reset: true} -> флаг --reset и reset_today_researches перед research_new_game`

### GA/162 (T-003)

В `steps[0].expected_result` заменить фрагмент про активную запись на:

`POST /api/run при активной записи research:run с expires_at>now (стартовый TTL 60 или рабочий TTL 30, heartbeat раз в 15 секунд) возвращает HTTP 409 JSON {}, не занимает ключ и не запускает второй процесс; запись research:run и PID запущенного процесса не меняются; GET /api/run/active возвращает активные pid, type и expires_at; после истечения expires_at или удаления записи воркером POST /api/run снова запускает процесс`

В `steps[0].data` заменить упоминание активной записи на `Активная запись research:run с expires_at>now (стартовый TTL 60 или рабочий TTL 30, heartbeat 15 секунд)`.

### GA/160 (T-001), GA/203 (T-044), GA/205 (T-046), GA/211 (T-052)

Во всех упоминаниях `TTL 35` / `TTL 35 секунд` / `(pid, type, expires_at, TTL 35)` заменить на:

`стартовый TTL 60 секунд, рабочий TTL 30 секунд при heartbeat раз в 15 секунд`

Для T-052 дополнительно указать: `ключ research:run без суффикса — блокировка запуска research_worker (pid, type, expires_at; стартовый TTL 60, рабочий TTL 30, heartbeat 15 секунд) — создаётся на время запуска и удаляется в finally либо истекает по TTL`.

### GA/195 (T-036), GA/197 (T-038), GA/199 (T-040), GA/201 (T-042)

Заменить формулировки об истечении/удержании записи:

- `не позднее чем через 35 секунд после последнего успешного продления` → `не позднее чем через 30 секунд после последнего успешного renew (а до первого renew — не позднее 60 секунд с момента захвата/записи PID)`
- `не позднее чем через 35 секунд после последнего продления heartbeat` → `не позднее чем через 30 секунд после последнего продления heartbeat (до первого продления — не позднее 60 секунд)`
- `(до 35 секунд)` в T-040 заменить на `(до 30 секунд после рабочего renew; до первого renew — до 60 секунд)`
- `(не более 35 секунд после последнего продления)` в T-042 заменить на `(не более 30 секунд после последнего продления; до первого продления — не более 60 секунд)`

### GA/212 (T-053)

В `steps[0].expected_result` и `steps[0].data` уточнить: `В Redis остаётся одна запись research:run с типом research, PID единственного процесса и будущим expires_at (стартовый TTL 60, далее рабочий TTL 30, heartbeat 15 секунд); второй сбор не начинается.`

### GA/213 (T-054)

В `steps[0].expected_result` заменить конец про аварийное завершение веба на:

`После аварийного завершения веба запись не блокирует запуск навсегда: до первого renew она истекает не позднее 60 секунд (стартовый TTL), после первого renew — не позднее 30 секунд (рабочий TTL, heartbeat раз в 15 секунд); если дочерний процесс был запущен, он не приводит к параллельному ресерчу вместе с новым запуском.`

В `steps[0].data` добавить: `стартовый TTL 60, рабочий TTL 30, heartbeat 15 секунд`.

### GA/214 (T-055)

В `steps[0].expected_result` заменить конец на:

`Запись research:run остаётся с PID, типом и expires_at запуска B; атомарная проверка PID/type при продлении не даёт старому процессу A перезаписать запись; A получает сигнал потери блокировки, прекращает продление и завершает ресерч с ошибкой в error.log. Запуск B продолжает работу без вмешательства.`

`steps[0].data`: `Истёкшая запись A, новый захват B, запоздалая попытка продления A; проверка и запись выполняются атомарно по PID/type.`

### GA/215 (T-056)

В `steps[0].expected_result` заменить на:

`Запись research:run процесса B сохраняется с его PID, типом и expires_at; B продолжает работать. Атомарное удаление по PID/type удаляет только запись, принадлежащую старому PID/процессу; запись B не затрагивается.`

### GA/216 (T-057)

Заменить `preconditions` на:

`Активный ресерч A, запись research:run в рабочем режиме с TTL 30 секунд; heartbeat A задержан более чем на 15 секунд после 15-секундного интервала, запись истекла по TTL при живом процессе A.`

Заменить `steps[0].expected_result` на:

`Два ресерча не работают одновременно. Если запись потеряна, heartbeat выставляет сигнал потери блокировки, старый процесс A обнаруживает его и завершается с ошибкой, не продолжая сбор и обогащение; новый запуск становится возможен только после завершения старого. В Redis не остаётся записи от завершённого процесса.`

Заменить `steps[0].data` на:

`Пауза heartbeat больше запаса TTL (интервал 15 секунд, рабочий TTL 30 секунд); повторный запуск при живом A.`

## План правок по BUG-02

Правки в файловой структуре:

```text
game_aggregator/
├── src/
│   └── services/
│       └── researcher_service.py                 [MODIFY]
└── tests/
    └── unit/
        └── agent/
            └── test_researcher_service.py         [MODIFY]
```

- `src/services/researcher_service.py` — изменить только `_save_new_comments`:
  - вычислять `quote_hash = md5(quote)` на лету для каждого отзыва;
  - после запроса `existing = self.db.get_existing_quote_hashes(...)` завести `seen = set(existing)`;
  - в цикле по `(review, quote_hash)`: если `quote_hash in seen` — пропустить; иначе добавить `quote_hash` в `seen`, создать `Comment` и увеличить `new_count`;
  - `session.commit()` оставить один на весь батч;
  - заглушки `[SPOILER ALERT: ...]` не фильтровать: после дедупликации одна такая запись останется как обычный комментарий.
- `tests/unit/agent/test_researcher_service.py` — добавить проверки:
  - батч из двух отзывов с одинаковой цитатой: `_save_new_comments(...) == 1`, в БД одна запись, `IntegrityError` нет;
  - смешанный батч: цитата уже есть в БД, одна новая и одна дублируется внутри батча → сохраняется только новая, возвращается `1`;
  - существующий тест повторного вызова `_save_new_comments` продолжает проходить.

Без изменений остаются:
- `src/models.py` — уникальный индекс `(game_id, type, quote_hash)` сохраняется;
- `src/services/parser_service.py` — парсер отзывов не меняется;
- `web/`, `src/clients/`, `README.md`, схема БД и зависимости.

Дополнительный `ON CONFLICT DO NOTHING` на уровне SQLite для этого фикса не обязателен; если понадобится как страховка от будущих параллельных писателей, он останется в том же методе `_save_new_comments` и тех же тестах.

## План правок по BUG-03

Правки в файловой структуре:

```text
game_aggregator/
├── src/
│   └── clients/
│       └── playwright_client.py                  [MODIFY]
└── tests/
    └── unit/
        └── agent/
            └── test_playwright_client.py          [NEW]
```

- `src/clients/playwright_client.py` — изменить `get_reviews()`:
  - после выбора платформы убрать фиксированное `await page.wait_for_timeout(4000)`;
  - дождаться правильного состояния карточек через `page.wait_for_function` с `arg=platform_name` и таймаутом `self.timeout`: условие истинно, когда в DOM 0 карточек и триггер уже показывает выбранную платформу (для платформы без отзывов), либо все карточки имеют `[data-testid="review-platform"]`, равный выбранной платформе; пока висят старые карточки PlayStation, условие ложно;
  - после ожидания читать карточки одним вызовом:
    `await cards.evaluate_all("(els, limit) => els.slice(0, limit).map(el => el.outerHTML)", limit)`;
  - склеивать полученные `outerHTML` в строку с `\n`, как раньше;
  - не использовать `count()` + `nth(i).evaluate()` — именно эта пара ловила гонку при перерисовке;
  - ретраи и повторные открытия браузера не добавлять;
  - при таймауте ожидания оставить проброс исключения наружу, как сейчас (ошибка попадёт в `error.log` и `CommentError` в анализах).

- `tests/unit/agent/test_playwright_client.py` — добавить unit-тест с fake-объектами страницы:
  - проверить, что после клика по опции вызывается `wait_for_function` с выбранной платформой;
  - проверить, что карточки читаются через `evaluate_all` с переданным `limit`;
  - проверить, что `nth(i).evaluate` не вызывается;
  - проверить, что при 0 карточках и выбранной платформе возвращается пустая строка, а при 2 карточках — склеенные `outerHTML`.

Без изменений остаются:
- `src/services/researcher_service.py` — сбор комментариев и обработка ошибок остаются прежними;
- `src/processors/site_researcher.py`, `web/`, схема БД, конфиг;
- `FakePlaywright` в `tests/unit/agent/conftest.py` уже возвращает готовый HTML, его менять не нужно.
