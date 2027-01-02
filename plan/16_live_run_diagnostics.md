# 16. Живой прогон 2026-12-30: диагностика и баги

Режим: только диагностика. Код приложения, конфиги и тесты не правятся. Разрешены штатный
запуск приложения, ручной запуск ресерча через приложение и наблюдение. Все баги и аномалии
фиксируются в этом файле.

## Условия старта

- Время старта подготовки: 2026-12-30 12:37 UTC (15:37 MSK).
- Запуск: `python main.py` штатно, без специальных профилей и без изменения конфигов.
- Сервисы: Redis (`127.0.0.1:6379`), тестовый Redis (`6380`) и Redpanda (`19092`) запущены в Docker.
- Приложение на порту `8000` до старта не слушало.
- Исходное состояние БД:
  - games = 323;
  - researches = 15 (последний `Research id=18`: `2026-12-29 01:01:07` — `2026-12-29 01:59:15`, `new=195`, `unsuccess=20`);
  - game_param = 323, comments = 700, analyses = 1196, letsplays = 0, researches_letsplay = 0.
- Исходное состояние Redis: `research:run` отсутствует, `research:collect` пуст.
- В `logs/error.log` до старта уже присутствуют прошлые ошибки LLM `400 Bad Request` от 2026-12-29.
- В окружении заданы `ZEN_API_KEY` и `JINA_API_KEY` (значения не выводились).

## Хронология наблюдений

- 12:37 UTC (15:37 MSK) — подготовка завершена, приложение ещё не запущено.
- 12:38 UTC (15:38 MSK) — приложение запущено штатно: `python -u main.py`, PID 6334, лог процесса `/tmp/opencode/live_app.log`. Uvicorn слушает `0.0.0.0:8000`, startup complete, `/health` без авторизации отдаёт 401 (ожидаемо для закрытого приложения).
- 12:39:44 UTC (15:39:44 MSK) — ручной запуск ресерча через приложение: `POST /api/run` с `{}`, Basic Auth + CSRF → HTTP 200 `{"pid":6421,"type":"research"}`. Воркер: `python -m research_worker --type research --trigger принудительно`, PID 6421.
- 12:39:51 UTC — старт `research_new_game`: carousel найден 20, page=1 found_in_window=50, page=2 found_in_window=7. Одна ошибка парсинга карусели: `missing_release_date` (уже встречалась в прошлых прогонах).
- 12:39:54 UTC — воркер жив, `research:run` продлевается (TTL 27 с), в `research:collect` 3 записи, БД: games=323, comments=700, analyses=1196, collect_runs=7, collect_errors=16.

### Наблюдение 12:45 UTC (15:45 MSK)

- Веб PID 6334 и воркер PID 6421 живы, `research:run` продлевается (TTL 24 с); `/api/run/active` возвращает PID 6421.
- Создан `Research id=19` (`started_at=2026-12-30 12:39:51.215250`): `day_game_ids=71`, `new_in_db_ids=52`, `new_in_research_ids=71`, `unsuccess_ids=[]`.
- Сбор завершён за 4.4 с: pages=4, total_found=77, parse_errors_total=1, `run_id=run-20261230T123951-28e74cdd`.
- Enrich завершён за 197.7 с: `research_new_game enrich finished: research_id=19 games=52 elapsed=197.7s`.
- С 12:43:30 идёт `collect_comments`: обработаны `hubert` (PC user 0, PS5 user 0, PC critic total=4 new=4, PS5 critic total=5 new=5), `uagi-saba-2`, `rose-in-the-mist`, `long-march-25000-li`, сейчас `masa` (PC user).
- БД: games=375 (+52), comments=709 (+9), analyses=1196 (без изменений), collect_runs=8, collect_errors=17.
- В `logs/error.log` с начала прогона только 1 новая строка: `12:39:51 ERROR collect parse errors source=carousel page=0 count=1 reasons=missing_release_date`.
- Redis `research:collect` пуст (0 записей) — записи обработаны воркером.

### Наблюдение 12:51 UTC (15:51 MSK)

- Веб PID 6334 и воркер PID 6421 живы, `research:run` продлевается (TTL 24 с).
- Продолжается `collect_comments` по новым играм Research 19: пройдены `masa`, `aria-2026`, `dimension-contortion-lover`, `apparatus-inspector` (PC user успешно), `was-silence`, `meka-gakuen`, `ayakashi-profile`, `any-general-store`, `mechapede`, `bladesplit`, сейчас `3d-classics-21-in-1` (PC critic).
- БД: games=375, comments=709 (без новых), analyses=1197 (+1: ошибка сбора комментариев), collect_runs=8, collect_errors=17.
- Новые ошибки в `error.log` с прошлого отчёта: 1 (`apparatus-inspector`, см. BUG-01).

### Наблюдение 12:57 UTC (15:57 MSK)

- Веб и воркер живы, `research:run` продлевается (TTL 22 с).
- `collect_comments` продолжает идти по PC-играм: `3d-classics-21-in-1`, `kynterra`, `zombie-siege-pikafun`, `super-agent-hardwood-and-gridiron`, `dragon-eggs-survivors`, `hostile-process`, `talescape-write-branch-play`, `where-is-mabel`, `alchemy-all-or-nothing`, `scrapsody`, `interest-maths`, `peghelm`, сейчас `the-beautys-plan-mahjong` (critic). У всех `total=0 new=0`.
- БД без изменений: games=375, comments=709, analyses=1197, collect_runs=8, collect_errors=17.
- Новых ошибок с 12:51 UTC нет.

### Наблюдение 13:02 UTC (16:02 MSK)

- Веб и воркер живы, `research:run` продлевается (TTL 28 с).
- `collect_comments` продолжает перебор PC-игр: `makarov-engineering-suite`, `tower-of-sequence`, `frogs-in-the-sky`, `those-damn-heroes`, `ember-drift`, `northlight`, `dfc-desktop-football-club`, `crunkys-critter-collector`, `the-waters-edge`, `frog-record`, `cagebook`, сейчас `prepackaged-food-industry` (critic). Новых комментариев нет.
- В 13:00:17 UTC плановый запуск корректно пропущен: `schedule skip: active pid=6421 type=research`; второй воркер не запускался.
- БД без изменений: games=375, comments=709, analyses=1197, collect_runs=8, collect_errors=17. Новых ошибок нет.

### Наблюдение 13:08 UTC (16:08 MSK)

- Веб и воркер живы, `research:run` продлевается (TTL 19 с).
- `collect_comments` продолжает PC-игры: `prepackaged-food-industry`, `birds-hunting`, `fish-off`, `handsup`, `cats-and-pillows`, `chess-of-the-hidden-gates`, `selling-bro-simulator`, `pengulp`, `shelf-squad`, `happy-business`, `starcrown-destinys-guide`, `sniper-hills`, сейчас `an-incremental-game-about-poo` (user). Все `total=0 new=0`.
- БД без изменений, новых ошибок нет.

### Наблюдение 13:14 UTC (16:14 MSK)

- Веб и воркер живы, `research:run` продлевается (TTL 26 с).
- 13:08:58 UTC `research_new_game` завершён: `research_id=19 new_in_db=52 new_comments=9 batches=105 errors=2 elapsed=1747.7s`.
- Анализ новых игр Research 19: 103 записи «Комментариев не найдено», 1 `CommentError` (BUG-01), 2 `LLMError` (BUG-02).
- 13:08:58 стартовал `research_upd_game`; `fill_game_params` завершён в 13:09:45 (`games=19 updated=19`).
- Идёт `collect_comments` по существующим играм дня: `path-of-exile-2` добавил 3 комментария (в т.ч. PC critic total=10 new=2), `hollow-knight-silksong-sea-of-sorrow` — без новых, `professor-layton-and-the-new-world-of-steam` добавил 2 (Nintendo Switch 2 user new=1, critic new=1), сейчас `professor-layton-and-the-new-world-of-steam` PC critic.
- БД: games=375, comments=714 (+5), analyses=1302 (+105), collect_runs=8, collect_errors=17.

### Наблюдение 13:19 UTC (16:19 MSK)

- Веб и воркер живы, `research:run` продлевается (TTL 24 с).
- `research_upd_game` продолжает `collect_comments` по существующим играм дня: пройдены `attack-on-titan-3`, `winter-whiskers`, `drunken-goddess-reflux`, `raider-kid-and-the-ruby-chest`, сейчас `guns-of-eschaton` (critic). Новые комментарии: +4 (comments 714 → 718), в т.ч. `attack-on-titan-3` Xbox Series X user +1, `winter-whiskers` PC critic +1.
- БД: games=375, comments=718, analyses=1302, collect_runs=8, collect_errors=17. Новых ошибок с 13:14 UTC нет.

### Наблюдение 13:25 UTC (16:25 MSK)

- Веб и воркер живы, `research:run` продлевается (TTL 30 с).
- `research_upd_game` продолжает сбор комментариев: `petit-planet`, `waltz-and-jam`, `hope-timbre`, `edge-of-memories`, сейчас `aeterna-lucis` (critic, идут платформы). Новые комментарии: +3 (comments 718 → 721), в т.ч. `waltz-and-jam` Nintendo Switch 2 critic +1, `edge-of-memories` PS5 critic +1.
- БД: games=375, comments=721, analyses=1302, collect_runs=8, collect_errors=17. Новых ошибок нет.

### Наблюдение 13:31 UTC (16:31 MSK)

- Веб и воркер живы, `research:run` продлевается (TTL 21 с).
- `research_upd_game` продолжает сбор комментариев: `aeterna-lucis`, `dragon-quest-monsters-the-withered-world` (на Nintendo Switch 2 user new=1, затем два таймаута на Nintendo Switch — см. BUG-03), `thief-the-dark-project-remastered`, сейчас `cronos-the-new-dawn-lazarus` (user).
- БД: games=375, comments=722 (+1), analyses=1304 (+2), collect_runs=8, collect_errors=17.
- Новые ошибки: 2 таймаута `wait_for_function` на `dragon-quest-monsters-the-withered-world` / Nintendo Switch (user и critic).

### Завершение прогона 13:32–13:37 UTC (16:32–16:37 MSK)

- 13:32:21 UTC `research_upd_game` завершён: `research_id=19 scores_rest=19 new_comments=13 batches=130 errors=89 unsuccess=21 elapsed=1402.5s`. Воркер PID 6421 завершился, `research:run` удалён, `/api/run/active` пуст, `research:collect` пуст.
- Итог `Research id=19`: `started_at=2026-12-30 12:39:51.215250`, `ended_at=2026-12-30 13:32:21.418886` (общая длительность ~52.5 мин). Финальные списки: `day_game_ids=50`, `new_in_research_ids=50`, `unsuccess_ids=21` (20 игр с `LLMError` + `apparatus-inspector` с `CommentError`; `hubert` и `dragon-quest-monsters-the-withered-world` также в `unsuccess_ids`).
- Всего записей `analyses` по Research 19: 238 — 144 «Комментариев не найдено», 91 `LLMError`, 3 `CommentError`.
- Итоговые изменения БД за прогон: games 323 → 375 (+52), comments 700 → 722 (+22 = 9 в новой фазе + 13 в upd-фазе), analyses 1196 → 1434 (+238), collect_runs 7 → 8, collect_errors 16 → 17.
- Плановый запуск в 13:00 UTC был корректно пропущен при активном воркере; после завершения ресерча в 13:37 UTC (16:37 MSK) приложение остановлено штатным `SIGTERM` (PID 6334): порт 8000 закрыт, `research_worker` не запущен, приложение завершилось с `Application shutdown complete`.

## Баги и аномалии

### BUG-01 (кандидат): Playwright `Locator.click` timeout на `apparatus-inspector` (PC, critic)

- Время: 2026-12-30 12:47:26 UTC (15:47:26 MSK).
- Где: `collect_comments`, `game=apparatus-inspector`, `platform=PC`, `type=critic`.
- Симптом в `logs/error.log` (строка 864):
  `Locator.click: Timeout 10000ms exceeded.`
  Call log: клик по `[data-testid="dropdown-v2-option"]` с `has_text="PC"` найден, видим, клик выполнен (`click action done`), затем зависло `waiting for scheduled navigations to finish` до таймаута.
- Доказательства:
  - `analyses id=1197`: `research_id=19`, `game_id=635`, `type=critic`, `platform_id=1`, summary `CommentError: Locator.click: Timeout 10000ms exceeded.`, `started_at=2026-12-30 12:47:26.953744`.
  - Для того же `game=apparatus-inspector` `type=user` (12:47:00) сбор прошёл: `total=0 new=0`.
- Комментарий: ошибка в зоне `PlaywrightClient` (клик по опции платформы / ожидание завершения навигации). В прошлом прогоне встречались похожие таймауты `Locator.click` на `igp-manager`/`carry-crew`. Код не менялся. По итогу прогона `apparatus-inspector` (`game_id=635`) попал в `unsuccess_ids` Research 19; ошибка осталась единичной.

### BUG-02 (повторение известной проблемы): массовые LLM `400 Bad Request` (91 батч, 20 игр)

- Время: 2026-12-30 13:08:58 UTC (2 батча) и 13:32:16–13:32:21 UTC (89 батчей).
- Где: анализ новых игр и `research_upd_game` Research 19, запросы к `https://opencode.ai/zen/go/v1/chat/completions`.
- Симптом в `logs/error.log` (строки 877–969):
  `ERROR analyze game_id=... type=... platform_id=...: 400 Client Error: Bad Request for url: https://opencode.ai/zen/go/v1/chat/completions`.
  В первом случае затронут `game_id=609` (`hubert`, critic, platform 1 и 4); во втором — множество игр Research 19.
- Доказательства:
  - `research_new_game finished: research_id=19 ... batches=105 errors=2 elapsed=1747.7s`;
  - `research_upd_game finished: research_id=19 scores_rest=19 new_comments=13 batches=130 errors=89 unsuccess=21 elapsed=1402.5s`;
  - в `analyses` Research 19 всего 91 запись с `LLMError: 400 Client Error: Bad Request...`; затронуты 20 игр из `unsuccess_ids` (включая `hubert`, `path-of-exile-2`, `hollow-knight-silksong-sea-of-sorrow`, `dragon-quest-monsters-the-withered-world` и др.);
  - ранее в прогоне 2026-12-29 та же ошибка носила системный характер (88–89 батчей за прогон).
- Комментарий: внешняя/конфигурационная зона OpenCode Zen Go (URL/модель/промпт/ключ), не исправлялось. В текущем `config.yaml` нет секции `llm.opencode_go`/`embedding`, используются значения по умолчанию; `ZEN_API_KEY` и `JINA_API_KEY` в окружении заданы. Нужно проверить причину отдельно после прогона.

### BUG-03 (повторение известной проблемы): Playwright `Page.wait_for_function` timeout на Nintendo Switch

- Время: 2026-12-30 13:27:23 UTC (user) и 13:28:38 UTC (critic), 16:27–16:28 MSK.
- Где: `collect_comments`, `game=dragon-quest-monsters-the-withered-world`, `platform=Nintendo Switch`, `type=user` и `type=critic`.
- Симптом в `logs/error.log` (строки 879–880):
  `Page.wait_for_function: Timeout 30000ms exceeded.`
- Доказательства:
  - в `analyses` Research 19 добавились 2 `CommentError` (итого `CommentError`=3: BUG-01 + 2 записи BUG-03);
  - для той же игры `Nintendo Switch 2` user прошёл успешно (`total=18 new=1`), Xbox Series X/PS5/PC user тоже прошли; таймаут только на платформе `Nintendo Switch` (в списке платформ игры есть и `Nintendo Switch`, и `Nintendo Switch 2`).
- Комментарий: полностью повторяет наблюдение прошлого прогона 2026-12-28 (тогда также падали user/critic Nintendo Switch на этой игре). Возможна коллизия селектора `has_text="Nintendo Switch"` с `Nintendo Switch 2`. Код не менялся. Игра `dragon-quest-monsters-the-withered-world` (`game_id=9`) попала в `unsuccess_ids` (также имеет `LLMError`).

## Итоговое заключение по прогону

- Прогон завершён штатно: приложение запущено, ресерч запущен вручную через `POST /api/run`, воркер прошёл обе фазы (`research_new_game` и `research_upd_game`), после завершения приложение остановлено.
- Данные: +52 игры, +22 комментария, +238 записей анализов; создан `Research id=19`, 21 игра в `unsuccess_ids`.
- Зафиксированные баги/аномалии: BUG-01 (единичный `Locator.click` timeout), BUG-02 (массовые LLM 400 — 91 батч, основная причина 20 из 21 `unsuccess`), BUG-03 (повторяющийся таймаут Nintendo Switch). Плюс известная штатная ошибка парсинга карусели `missing_release_date` (1 запись `collect_errors`).
- Код, конфиги и тесты не изменялись.
