# 17. Живой прогон ресерча с Kafka-телеметрией (2027-01-01)

Режим: чистая диагностика. Код, тесты и репозиторные конфиги не правятся. Цель — один
реалистичный прогон `research` с включённым брокером и проверка цепочки:
обработка → публикация событий в Kafka → получение веб-консьюмером → `/api/activity`/SSE/UI →
сохранение в SQLite и логи. Летсплеи в объём не входят.

## Условия старта

- Дата/время старта подготовки: 2027-01-01 15:49 UTC (18:49 MSK).
- Локальный `config.yaml` (файл в `.gitignore`) дополнен секцией `broker` из
  `config.example.yaml` с `enabled: true`, `bootstrap_servers: localhost:19092`,
  SASL `SCRAM-SHA-256` через `REDPANDA_ADMIN_USER`/`REDPANDA_ADMIN_PASSWORD` и топиками
  `telemetry.*`. Резервная копия старого конфига:
  `/tmp/opencode/config.yaml.before_live_broker_20270101`.
- Причина правки: в локальном `config.yaml` секции `broker` не было, поэтому
  `KafkaConfig.from_app_config` включал `enabled=false`, и телеметрия в прошлом прогоне
  не отправлялась. В `config.example.yaml` и коде значение по умолчанию также `false`.
- Redpanda запущена и здорова (`127.0.0.1:19092`), Redis запущен (`127.0.0.1:6379`).
  Приложение на порту `8000` до старта не слушало, процессов `research_worker` не было.
- Исходное состояние SQLite на 15:49 UTC:
  - games = 375, researches = 16 (последний завершённый `Research id=19`,
    `2026-12-30 12:39:51` — `2026-12-30 13:32:21`), game_param = 375;
  - comments = 722, analyses = 1434, letsplays = 0, researches_letsplay = 0;
  - collect_runs = 8, collect_errors = 17.
- Redis: `research:run` отсутствует, `research:collect` пуст.
- Kafka baseline (end offsets до старта приложения), файл
  `/tmp/opencode/kafka_baseline.json`:
  - `telemetry.runs`: partition 0 high=0, partition 1 high=10;
  - `telemetry.game_cards`, `telemetry.comments`, `telemetry.analyses`,
    `telemetry.letsplays`, `telemetry.errors`: все партиции high=0.
- В `logs/access.log` и `logs/error.log` уже есть история прошлых прогонов, включая
  ошибки LLM `400 Bad Request` от 2026-12-30. Новые записи отличаем по времени старта.

## Хронология наблюдений

- 15:49 UTC (18:49 MSK) — конфиг с включённым брокером подготовлен, baseline БД и Kafka снят,
  приложение ещё не запущено.
- 15:50 UTC (18:50 MSK) — приложение запущено штатно `python -u main.py`, PID 179104, лог процесса
  `/tmp/opencode/live_broker_app.log`. Startup complete, порт `8000` слушает.
- Проверка до ресерча:
  - `/api/activity` → `enabled=true`, `available=true`, `message="Live-лог через Kafka"`;
  - `/api/run/active` → активного запуска нет;
  - `/api/llm/check` → `status=ok`, LLM `deepseek-v4.1-flash` и embeddings доступны;
  - браузер Playwright на `/settings`: HTTP 200, плашка телеметрии скрыта, `logs-view` отображается;
  - SSE-слушатель `/api/activity/stream` с Basic Auth запущен в фоне, лог
    `/tmp/opencode/live_sse.log`.
- 15:50:29 UTC (18:50:29 MSK) — ручной запуск ресерча через `POST /api/run` с `{}`, Basic Auth + CSRF:
  HTTP 200 `{"pid":179307,"type":"research"}`. Воркер PID 179307 запущен, `research:run` содержит
  запись с TTL ~60 с.

### Наблюдение 15:56 UTC (18:56 MSK)

- Веб PID 179104 и воркер PID 179307 живы, `research:run` продлевается (TTL 21 с), `/api/run/active`
  возвращает PID 179307.
- `Research id=20` создан в 15:50:38 UTC (`new_in_research_ids` = 70, `new_in_db_ids` = 50,
  `unsuccess_ids` = 0): сбор 3 страницы, `total_found=70`, `parse_errors_total=1`, `elapsed=4.0s`;
  зарегистрировано 50 новых игр.
- Enrich 50 игр завершён в 15:53:34 (`elapsed=176.5s`). С 15:53:47 идёт `collect_comments`:
  обработаны `fleeting-escape`, `just-more-doors-reframed-and-redacted`,
  `blood-omen-1-and-2-legacy-of-kain`, `arcana-grid`, `me-is-what`, `kana-space-assault`,
  сейчас `scratch-to-the-west`; у всех пока `total=0 new=0`.
- SQLite: games 375 → 425 (+50), comments=722, analyses=1434, collect_runs 8 → 9,
  collect_errors 17 → 18 (одна известная ошибка парсинга карусели `missing_release_date`).
  В `logs/error.log` новая строка только эта ошибка парсинга; других ошибок с 15:50 нет.
- Kafka (новые сообщения от baseline): `telemetry.runs` +9, `telemetry.game_cards` +120,
  `telemetry.comments` +53, `telemetry.errors` +1, `telemetry.analyses` 0, `telemetry.letsplays` 0.
  Прочитано 183 новых сообщения: все JSON валидны, уникальных `event_id` 183, дублей 0,
  `producer=metacritic-research` у всех; типы событий: `run.requested` 1, `run.started` 1,
  `stage.started` 1, `stage.progress` 5, `stage.finished` 1, `game.discovered` 70,
  `game.added` 50, `comments.collection_started` 27, `comments.collected` 13,
  `comments.collection_finished` 13, `error` 1.
- SSE `/api/activity/stream`: поток живой, на момент проверки 188 строк `data:`; события
  соответствуют Kafka (`run_id` и `event_id` совпадают), `/api/activity` отдаёт
  `enabled=true`, `available=true`.
- Наблюдение по корреляции: `run.requested` пришёл с `run_id=run-20270101T155036-d50afab3`,
  а `run.started` и последующие события `research_new_game` — с
  `run_id=run-20270101T155038-ff21c835`. См. BUG-01.

### Наблюдение 16:04 UTC (19:04 MSK)

- Веб PID 179104 и воркер PID 179307 живы, `research:run` продлевается (TTL 13 с),
  `/api/run/active` возвращает PID 179307.
- В 16:00:37 UTC плановый запуск пропущен при активном воркере:
  `schedule skip: active pid=179307 type=research`; в Kafka добавлено событие `run.skipped`
  (`run_id=run-20270101T155006-ba2b4162`). Второй воркер не запускался.
- `research_new_game` всё ещё в `collect_comments` по новым играм: пройдены `starflare-dominion`,
  `will-it-stand`, `maeli-keus`, `conops21-subversion-protocol`, `moosio`,
  `eurekas-puff-kitty`, `spacetd`, `museum-anomaly`, `cosmosvoider`, `fablemolt`,
  `cmd-prompt`, `plc-simulator`, сейчас `telos` (PC user). Комментариев новых нет.
- SQLite без изменений с прошлого отчёта: games=425, comments=722, analyses=1434,
  collect_runs=9, collect_errors=18; новых ошибок в `logs/error.log` с 15:56 нет.
- Kafka (новые сообщения от baseline): всего 329 —
  `telemetry.comments` +198, `telemetry.game_cards` +120, `telemetry.runs` +10,
  `telemetry.errors` +1, `telemetry.analyses` 0, `telemetry.letsplays` 0.
  Все JSON валидны, уникальных `event_id` 329, дублей 0, `producer=metacritic-research`.
  Новые типы: `comments.collection_started` 100, `comments.collected` 49,
  `comments.collection_finished` 49, `run.skipped` 1.
- SSE: 332 строки `data:` (рост относительно прошлой проверки); `logs-view` в браузере
  `/settings` содержит 15 475 символов живого лога, плашка телеметрии скрыта,
  HTTP 200. `logs/error.log` пополняется только штатной ошибкой парсинга карусели.

### Наблюдение 16:10 UTC (19:10 MSK)

- Веб и воркер живы, `research:run` продлевается (TTL 18 с).
- `research_new_game` продолжает `collect_comments` по новым играм: `telos`, `mine-puncher`,
  `death-rover`, `nostaltica`, `1-billion-pigs`, `ironwood-hold`, `ezgg-eazy-grid-games`,
  `learn-german-flashcard-memory-match-vocab-trainer`, `anima-playdex`, `freehand-golf`,
  `capture-anomaly`, `kids-corner-jigsaw-puzzle`, `tic-tac-and-toe`; везде `total=0 new=0`.
- SQLite без изменений: games=425, comments=722, analyses=1434, collect_runs=9, collect_errors=18.
  Новых ошибок в `logs/error.log` нет.
- Kafka: всего 429 новых сообщений — `telemetry.comments` +298 (рост +100),
  `telemetry.runs` +10, `telemetry.game_cards` +120, `telemetry.errors` +1,
  `telemetry.analyses` 0, `telemetry.letsplays` 0. Все JSON валидны, уникальных
  `event_id` 429, дублей 0, `producer=metacritic-research`.
- SSE: 432 строки `data:`, поток продолжает получать события синхронно с Kafka.

### Наблюдение 16:16 UTC (19:16 MSK)

- Веб и воркер живы, `research:run` продлевается (TTL 27 с).
- `research_new_game` продолжает `collect_comments` по новым играм: пройдены
  `counter-attack-of-roman-empire`, `massive-frontier`, `arcmages`, `glyphwild`,
  `backseat-hero`, `desktop-dig`, `crunchy-squishy-factory`, `sondersignal-simulator`,
  `chhota-bheem-kitchen-adventures`, `escape-them`, `99-nights-in-the-apocalypse`,
  `ass-slapper-co`, сейчас `phel-the-penguin` (Nintendo Switch user). Везде `total=0 new=0`.
- SQLite без изменений: games=425, comments=722, analyses=1434, collect_runs=9, collect_errors=18.
  Новых ошибок с 16:10 UTC нет.
- Kafka: 529 новых сообщений (`comments` +398, `game_cards` +120, `runs` +10,
  `errors` +1, `analyses` 0, `letsplays` 0). Все JSON валидны, уникальных `event_id` 529,
  дублей 0, `producer=metacritic-research`.
- SSE: 529 строк `data:` — ровно совпадает с количеством новых сообщений в Kafka.

### Наблюдение 16:22 UTC (19:22 MSK)

- Веб и воркер живы, `research:run` продлевается (TTL 28 с).
- 16:16:12 UTC `research_new_game` завершён: `new_in_db=50 new_comments=0 batches=100 errors=0
  elapsed=1534.0s`. Все 100 записей анализов Research 20 — «Комментариев не найдено»
  (`analyses` 1434 → 1534), LLM-вызовов/ошибок в этой фазе не было.
- 16:16:12 UTC стартовал `research_upd_game`: `fill_game_params` завершён в 16:17:04
  (`games=20 updated=20`). Идёт `collect_comments` по существующим играм: `path-of-exile-2`
  добавил 6 комментариев (PC user +5, PS5 user +1), `hollow-knight-silksong-sea-of-sorrow` +1
  (PS5 user), `professor-layton-and-the-new-world-of-steam` — без новых; сейчас
  `professor-layton-and-the-new-world-of-steam` PC critic. Итого comments 722 → 729 (+7).
- SQLite: games=425, comments=729, analyses=1534, collect_runs=9, collect_errors=18.
  Новых ошибок в `logs/error.log` нет.
- Kafka: 737 новых сообщений от baseline —
  `comments` +481, `analyses` +101, `game_cards` +140, `runs` +14, `errors` +1,
  `letsplays` 0. Все JSON валидны, уникальных `event_id` 737, дублей 0,
  `producer=metacritic-research`. Появились события `analysis.finished` (100),
  `analysis.run_finished` (1), `game.updated` (20), второй `run.started` и третий `stage.started`.
- SSE: 737 строк `data:` — точно совпадает с количеством новых событий Kafka.
- BUG-01 подтверждён на практике: `research_upd_game` получил третий `run_id`
  `run-20270101T161612-25f839b8` (105 событий), отличный от `research_new_game`
  `run-20270101T155038-ff21c835` (630 событий) и `run.requested`
  `run-20270101T155036-d50afab3` (1 событие). Один воркерский запуск разбит на 3 `run_id`.

### Наблюдение 16:28 UTC (19:28 MSK)

- Веб и воркер живы, `research:run` продлевается (TTL 28 с).
- `research_upd_game` продолжает `collect_comments` по существующим играм: `attack-on-titan-3`,
  `winter-whiskers`, `drunken-goddess-reflux`, `guns-of-eschaton`,
  `raider-kid-and-the-ruby-chest`, сейчас `mouse-work` (Nintendo Switch 2 user, new=3).
- SQLite: comments 729 → 738 (+9; в т.ч. `mouse-work` +3), games=425, analyses=1534,
  collect_runs=9, collect_errors=18. Новых ошибок нет.
- Kafka: 837 новых сообщений (`comments` +581, `analyses` +101, `game_cards` +140,
  `runs` +14, `errors` +1, `letsplays` 0). Все JSON валидны, 837 уникальных `event_id`,
  дублей 0, все от `metacritic-research`.
- SSE: 837 строк `data:` — совпадает с числом новых событий Kafka.

### Наблюдение 16:34 UTC (19:34 MSK)

- Веб и воркер живы, `research:run` продлевается (TTL 28 с).
- `research_upd_game` продолжает `collect_comments`: `hope-timbre`, `edge-of-memories`,
  `aeterna-lucis`, `the-journey-home`, сейчас `warhammer-40000-dawn-of-war-iv` (PC user).
  Новых комментариев нет.
- SQLite без изменений: games=425, comments=738, analyses=1534, collect_runs=9, collect_errors=18.
  Новых ошибок в `logs/error.log` нет.
- Kafka: 942 новых сообщения (`comments` +686, `analyses` +101, `game_cards` +140,
  `runs` +14, `errors` +1, `letsplays` 0). Все JSON валидны, 942 уникальных `event_id`,
  дублей 0, `producer=metacritic-research`.
- SSE: 945 строк `data:` — разница с Kafka в 3 события объясняется тем, что поток продолжал
  получать события между снятием offset-снимка и подсчётом строк.

### Завершение прогона 16:37–16:41 UTC (19:37–19:41 MSK)

- 16:37:15 UTC `research_upd_game` завершён:
  `scores_rest=20 new_comments=114 batches=124 errors=87 unsuccess=20 elapsed=1263.2s`.
  Воркер PID 179307 завершился, `research:run` удалён, `/api/run/active` пуст,
  `research:collect` пуст; веб PID 179104 остаётся запущенным до финальной остановки.
- `Research id=20`: `started_at=2027-01-01 15:50:38.034350`,
  `ended_at=2027-01-01 16:37:15.295289` (общая длительность ~46,6 мин).
  Финальные списки: `day_game_ids=50`, `new_in_db_ids=50`, `new_in_research_ids=50`,
  `unsuccess_ids=20` (20 существующих игр с ошибками LLM-анализа).
- Итоговые изменения SQLite за прогон:
  - games 375 → 425 (+50);
  - comments 722 → 836 (+114; все 114 добавлены в фазе `research_upd_game`);
  - analyses 1434 → 1658 (+224: 137 «Комментариев не найдено», 87 `LLMError`);
  - collect_runs 8 → 9, collect_errors 17 → 18;
  - letsplays=0, researches_letsplay=0.
- В `logs/error.log` за прогон 88 новых строк: 1 ошибка парсинга карусели
  `missing_release_date` (15:50:38) и 87 ошибок LLM `400 Client Error` на
  `https://opencode.ai/zen/go/v1/chat/completions` (16:36:51–16:37:15, строки 971–1057).
- Финальный срез Kafka от baseline: 1287 новых сообщений:
  - `telemetry.comments` +728;
  - `telemetry.analyses` +313;
  - `telemetry.game_cards` +140;
  - `telemetry.errors` +88 (1 ошибка парсинга + 87 ошибок LLM);
  - `telemetry.runs` +18;
  - `telemetry.letsplays` 0.
  Все 1287 JSON валидны, уникальных `event_id` 1287, дублей 0,
  `producer=metacritic-research` у всех.
- События по `run_id`: `run-20270101T155038-ff21c835` — 630 (`research_new_game`),
  `run-20270101T161612-25f839b8` — 655 (`research_upd_game`),
  `run-20270101T155036-d50afab3` — 1 (`run.requested`),
  `run-20270101T155006-ba2b4162` — 1 (`run.skipped`, плановый запуск в 16:00).
- SSE `/api/activity/stream`: 1287 строк `data:`; множество `event_id` полностью совпадает
  с Kafka (missing=0, extra=0). Группа консьюмера `metacritic-live-log` в состоянии
  `Stable`, `TOTAL-LAG=0` по всем партициям `telemetry.*`.
- `/api/activity` после прогона: `enabled=true`, `available=true`,
  `message="Live-лог через Kafka"`, в буфере последние 500 строк (буфер ограничен 500).
- UI `/settings` в Playwright: HTTP 200, плашка телеметрии скрыта, в live-логе 19 807
  символов, отображается финальная строка о завершении ресерча.
- 16:42 UTC (19:42 MSK) — приложение и фоновый SSE-слушатель остановлены штатным `SIGTERM`
  (PID 179104 и 179184): порт `8000` закрыт, `Application shutdown complete`,
  процессов `research_worker` и `main.py` этого проекта нет.

## Телеметрия и итоги

- Цепочка «воркер → Kafka → веб-консьюмер → `/api/activity`/SSE/UI» работает на новом
  модуле: все 1287 сообщений доставлены в Kafka, прочитаны консьюмером, отображены в SSE
  и UI, lag=0, дублей и потерь нет.
- Данные сохранены в SQLite: +50 игр, +114 комментариев, +224 анализа; создан `Research id=20`.
- Основная проблема прогона — 87 ошибок LLM `400 Bad Request` в фазе `research_upd_game`
  (20 игр в `unsuccess_ids`), а также расхождения телеметрии `BUG-01` и `BUG-03`.

## Баги и аномалии

### BUG-01 (кандидат): разные `run_id` у `run.requested` и остальных событий одного запуска

- Время: 2027-01-01 15:50:36–15:50:38 UTC (18:50 MSK).
- Симптом: в `telemetry.runs` пришло `run.requested` с
  `run_id=run-20270101T155036-d50afab3`, а `run.started` и все последующие события
  `research_new_game` — с `run_id=run-20270101T155038-ff21c835`.
- Доказательства:
  - событие `run.requested`: `occurred_at=2027-01-01T15:50:36.488Z`, `stage=web`,
    `message="Запрошен запуск ресерча"`, `data.type=research`;
  - событие `run.started`: `occurred_at=2027-01-01T15:50:38.035Z`, `run_id=...ff21c835`;
  - в коде `research_worker.py` (около строк 230–236) `run.requested` эмитится через
    `site.rl.emit_event` до вызова `research_new_game`; внутри
    `SiteResearcher.research_new_game` (`src/processors/site_researcher.py`, строки 183–184)
    вызывается `self.rl.start_run()`, который генерирует новый `run_id`;
    `research_upd_game` в строке 250 также вызывает `self.rl.start_run()`.
- Подтверждение в фазе `research_upd_game`: события фазы пришли с третьим
  `run_id=run-20270101T161612-25f839b8` (655 событий), отличным от
  `run-20270101T155038-ff21c835` (630 событий `research_new_game`) и
  `run-20270101T155036-d50afab3` (1 событие `run.requested`).
- Влияние: один логический запуск воркера разбивается на несколько `run_id`; связать
  `run.requested`, `research_new_game` и `research_upd_game` по одному `run_id` нельзя.
  Код не менялся.

### BUG-02 (повторение известной проблемы): массовые LLM `400 Bad Request` в `research_upd_game`

- Время: 2027-01-01 16:36:51–16:37:15 UTC (19:36–19:37 MSK).
- Симптом: 87 ошибок `analyze ...: 400 Client Error: Bad Request for url:
  https://opencode.ai/zen/go/v1/chat/completions` в `logs/error.log` (строки 971–1057).
- Доказательства:
  - `research_upd_game finished: research_id=20 scores_rest=20 new_comments=114
    batches=124 errors=87 unsuccess=20 elapsed=1263.2s`;
  - в `analyses` Research 20 — 87 записей `LLMError` и 137 «Комментариев не найдено»;
  - в Kafka `telemetry.errors` 88 событий: 1 ошибка парсинга карусели + 87 ошибок LLM;
  - при этом `/api/llm/check` в 15:50 UTC показывал `status=ok` для LLM и embeddings;
  - та же проблема повторялась в прогонах 2026-12-29 и 2026-12-30.
- Влияние: 20 игр попали в `unsuccess_ids`, LLM-анализ фактически не выполнен.
  Внешняя/конфигурационная зона OpenCode Zen Go; код не менялся.

### BUG-03 (кандидат): нет события `run.finished` после успешной фазы `research_new_game`

- Время: 2027-01-01 16:16:12 UTC (19:16 MSK).
- Симптом: в Kafka за прогон пришло 2 события `run.started` (`research_new_game` и
  `research_upd_game`), но только 1 `run.finished` — от `research_upd_game`.
- Доказательства:
  - события `run.started`: `run-...ff21c835` (новая фаза) и `run-...25f839b8` (обновление);
  - `run.finished`: только `run-...25f839b8` с `research_id=20`;
  - в `logs/access.log` есть строка `research_new_game finished: research_id=20 ...`,
    но в `src/processors/site_researcher.py` в `research_new_game` при успехе нет
    `emit_event("run.finished")`, только `run.failed` в `except`;
  - для фазы новой игры есть `analysis.run_finished`, но нет общего `run.finished`.
- Влияние: по `telemetry.runs` нельзя подтвердить успешное завершение фазы
  `research_new_game`; UI/аналитика видит `run.started` без парного `run.finished`.
  Код не менялся.
