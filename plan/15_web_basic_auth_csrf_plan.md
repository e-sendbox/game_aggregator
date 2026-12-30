# План: Basic Auth и CSRF для веб-приложения

## 1. Вход и цель

- Закрыть доступ к веб-приложению и всем API-эндпоинтам перед публикацией.
- Использовать HTTP Basic Auth средствами FastAPI/ASGI middleware, без отдельного reverse proxy (nginx/Caddy/Traefik).
- Логин, хеш пароля и CSRF-секрет хранить в конфиге приложения (`config.yaml`, который исключён из git).
- Защитить все маршруты: HTML-страницы, все `/api/*`, SSE `/api/activity/stream`, `/docs`, `/redoc`, `/openapi.json`, статику.
- Добавить CSRF-защиту для изменяющих запросов, так как браузер автоматически прикладывает закешированные Basic-креды.
- Авторизация всегда включена; существующие тесты адаптируются к ней через общие фикстуры и клиенты.
- Новые интеграционные тесты в эту реализацию не входят — они делаются отдельным этапом после реализации.

## 2. Текущее состояние

- Веб-сервер: `uvicorn`, запуск через `main.py` (`web.host`, `web.port` в `config.yaml`).
- Версии: Starlette `1.10.0`, FastAPI `0.165.2`, uvicorn `0.55.0`.
- Отдельного reverse proxy в проекте нет.
- FastAPI-приложение: `web/app.py`; фронтенд: `web/static/js/app.js`, шаблоны в `web/templates/`.
- В приложении 17 API-маршрутов (12 GET + 5 POST), 3 HTML-страницы (`/`, `/game/{game_id}`, `/settings`) и служебные страницы `/docs`, `/redoc`, `/openapi.json`.
- `config.yaml` уже в `.gitignore`; `config.example.yaml` хранится в репозитории как шаблон.
- `@app.middleware("http") no_cache_static` уже зарегистрирован в `web/app.py`; `StaticFiles` смонтирован на `/static` при создании `app`.
- `web/app.py` создаёт `app` до определения `_load_config`; `lifespan` уже используется для старта/остановки Kafka consumer и планировщика.
- Тестовые фикстуры `api_client` и `ui_browser` в `tests/integration/new_game/conftest.py` подменяют `app_module.CONFIG_PATH` через `monkeypatch` и перезаписывают временный YAML.
- Все веб-интеграционные тесты `New_game` используют `ApiTestClient` и `UiBrowser`; unit-тест `test_web_run_api.py` вызывает функции FastAPI напрямую, а `test_web_templates.py` рендерит шаблоны в отдельном Jinja-окружении.

## 3. Конфигурация авторизации

Добавить в `config.yaml` / `config.example.yaml` секцию:

- `web.auth.username` — логин администратора;
- `web.auth.password_hash` — хеш пароля, не plaintext;
- `web.auth.realm` — имя realm для окна браузера;
- `web.auth.csrf_secret` — секрет для формирования/проверки CSRF-токена.

Правила:

- Пароль хранить только как hash стандартным `scrypt` из Python, без новых зависимостей; формат вида `scrypt$n$r$p$salt$hash`.
- Логин хранится открытым текстом, пароль — только hash.
- Для генерации хеша и `csrf_secret` добавить CLI-команды, например `python -m web.auth hash` и `python -m web.auth secret`.
- Авторизация включена всегда. При отсутствии или невалидности логина, хеша, realm или `csrf_secret` приложение завершает запуск с понятной ошибкой (fail closed).
- Реальные значения находятся только в `config.yaml`; в `config.example.yaml` — примеры и комментарии.
- В тестовом конфиге задаются тестовые логин, хеш пароля и `csrf_secret`; авторизация в тестах остаётся включённой.

## 4. Basic Auth middleware

Добавить модуль `web/auth.py` и подключить middleware в `web/app.py`.

Поведение middleware:

- Проверять заголовок `Authorization: Basic ...`.
- Декодировать base64, разделять логин и пароль по первому `:`, чтобы пароль мог содержать двоеточие.
- Сравнивать логин и проверять пароль по hash с константным сравнением.
- При отсутствии/ошибке возвращать `401` с `WWW-Authenticate: Basic realm="Metacritic Research", charset="UTF-8"`.
- При успехе передавать запрос в FastAPI без изменений.
- Защищать все пути одним middleware: `/`, `/game/*`, `/settings`, `/api/*`, SSE `/api/activity/stream`, `/docs`, `/redoc`, `/openapi.json`, статику.
- Для SSE использовать чистый ASGI-middleware, не буферизующий streaming-ответ, чтобы live-лог не залипал.
- Конфиг читать через провайдер с кешем по пути, `mtime_ns` и размеру файла: тесты подменяют `CONFIG_PATH` и перезаписывают YAML, поэтому настройки должны обновляться без перезапуска приложения.
- При ошибке чтения/валидации конфига middleware возвращает `503` и не пропускает запрос в FastAPI.

Почему middleware:

- один код вместо проверки в каждом эндпоинте;
- новые эндпоинты закрываются автоматически;
- не нужна страница логина и изменения роутинга;
- браузер показывает системное окно Basic Auth и кеширует креды для последующих запросов, включая `fetch` и `EventSource`.

Порядок подключения:

- `BasicAuthCsrfMiddleware` регистрировать в конце `web/app.py` после определения `_load_config`;
- Starlette `add_middleware()` вставляет middleware в начало `user_middleware`, поэтому auth-middleware станет внешним по отношению к `no_cache_static`, `StaticFiles` и всем маршрутам;
- регистрация происходит при импорте модуля до первого запроса, пока `middleware_stack` ещё не собран.

Системное окно браузера появляется при первом `401` с `WWW-Authenticate: Basic realm=...`; браузер кеширует креды для origin и отправляет их в `fetch` и `EventSource`.

## 5. CSRF-защита

Basic Auth не защищает от CSRF: браузер может автоматически приложить закешированные Basic-креды к POST с чужого сайта.

Как устроить:

- `csrf_secret` хранится в конфиге приложения.
- Токен формируется как HMAC от `csrf_secret`, логина и realm; проверка через `hmac.compare_digest`.
- Токен доступен фронтенду через meta-тег в `web/templates/base.html` и/или через защищённый `GET /api/auth/csrf`.
- В `web/static/js/app.js` добавить общий помощник для POST-запросов, добавляющий заголовок `X-CSRF-Token`.
- Обновить все 5 POST-вызовов: `/api/run`, `/api/letsplay/run`, `/api/settings`, `/api/researches/{id}/processed`, `/api/researches-letsplay/{id}/processed`.
- Middleware для методов `POST`, `PUT`, `PATCH`, `DELETE` требует валидный `X-CSRF-Token`; без него или с неверным — `403 JSON`.
- Дополнительно проверять `Origin`/`Referer` для изменяющих запросов: при чужом Origin возвращать `403`; запросы без Origin от curl/скриптов пропускать после проверки Basic Auth и CSRF-заголовка.
- Для `GET`/`HEAD`/`OPTIONS` CSRF-токен не требуется.

Порядок проверок:

1. Basic Auth — иначе `401` и окно браузера.
2. CSRF-токен и Origin для изменяющих методов — иначе `403`.
3. Передача запроса в FastAPI.

## 6. Дерево файлов и изменения

```text
web/
├── auth.py                          [NEW] настройки, hash/verify пароля,
│                                          Basic-заголовок, CSRF-токен,
│                                          ASGI-middleware, CLI hash/secret
├── app.py                           [EDIT] подключение middleware, глобальный
│                                          csrf_token для Jinja, /api/auth/csrf,
│                                          проверка auth-конфига в lifespan
├── templates/
│   └── base.html                    [EDIT] meta name="csrf-token" в <head>
└── static/js/
    └── app.js                       [EDIT] helper для POST с X-CSRF-Token,
                                           обновление 5 POST-fetch вызовов

main.py                              [EDIT] validate_auth_config до uvicorn.run
config.example.yaml                  [EDIT] секция web.auth с примерами
config.yaml                          [LOCAL] реальные username/password_hash/
                                             csrf_secret вне git
README.md                            [EDIT] генерация hash/secret, HTTPS,
                                           проверка окна Basic Auth

tests/
└── integration/new_game/
    ├── data/config_factory.py       [EDIT] тестовая секция web.auth
    ├── clients/api_client.py        [EDIT] Basic Auth + CSRF для TestClient
    ├── clients/ui_browser.py        [EDIT] http_credentials для Playwright
    └── conftest.py                  [EDIT] передача тестовых кредов в клиенты

tests/unit/agent/
└── test_web_templates.py            [EDIT при необходимости] csrf_token в
                                             тестовом Jinja-окружении
```

Новые файлы тестов (`tests/integration/web/*`, `tests/unit/agent/test_web_auth.py`) в этот заход не добавляем — это отдельный этап после реализации.

## 7. Точки встраивания и аналитические выводы

### `web/auth.py`

- `AuthSettings`: `username`, `password_hash`, `realm`, `csrf_secret`.
- `hash_password(password)` / `verify_password(password, password_hash)` на `hashlib.scrypt`.
- `parse_basic_header(header)` — разбор схемы Basic, base64, разделение по первому `:`.
- `validate_auth_config(config)` — проверка `web.auth`; при ошибке исключение с понятным текстом.
- `csrf_token(config)` / `verify_csrf_token(config, token)` — HMAC от `csrf_secret`, username и realm.
- `AuthConfigProvider` — кеш настроек по `(path, mtime_ns, size)`; читает актуальный `CONFIG_PATH`.
- `BasicAuthCsrfMiddleware` — чистый ASGI-middleware:
  - пропускает не-HTTP scope без изменений;
  - получает настройки через провайдер; при ошибке отдаёт `503`;
  - проверяет Basic Auth; при ошибке — `401` и `WWW-Authenticate`;
  - для `POST`/`PUT`/`PATCH`/`DELETE` проверяет `X-CSRF-Token` и same-origin `Origin`/`Referer`; иначе `403 JSON`;
  - передаёт запрос в downstream ASGI-приложение без буферизации ответа.
- CLI:
  - `python -m web.auth hash` — ввод пароля через `getpass`, печать `scrypt`-хеша;
  - `python -m web.auth secret` — печать случайного `csrf_secret`.

### `web/app.py`

- Импортировать auth-модуль.
- Добавить `templates.env.globals["csrf_token"] = current_csrf_token` рядом с существующим `static_ver`.
- В `lifespan` при старте вызвать `validate_auth_config(_load_config())`.
- В конце модуля после `_load_config` зарегистрировать `app.add_middleware(BasicAuthCsrfMiddleware, settings_provider=...)`.
- Провайдер должен использовать текущий `app_module.CONFIG_PATH`, чтобы monkeypatch в тестах и локальный `CONFIG_PATH` работали.
- Добавить `GET /api/auth/csrf` — возвращает `{"csrf_token": ...}`; маршрут проходит через Basic Auth middleware как обычный GET.
- Middleware станет внешним к `no_cache_static`, `/static`, `/docs`, `/openapi.json` и всем API-маршрутам; отдельные проверки в 17 эндпоинтах не нужны.

### `main.py`

- Перед `uvicorn.run` загрузить конфиг и вызвать `validate_auth_config`.
- При ошибке вывести понятное сообщение и завершить запуск; приложение не поднимается без валидной секции `web.auth`.

### `base.html` и `app.js`

- В `base.html` в `<head>` добавить `<meta name="csrf-token" content="{{ csrf_token() }}">`.
- Учитывая, что `game_card.html` наследует `base.html`, а `tests/unit/agent/test_web_templates.py` рендерит его в отдельном Jinja-окружении без глобала `csrf_token`, добавить безопасную проверку `is defined` в шаблон и/или обновить тестовый helper (`env.globals["csrf_token"] = lambda: "test-token"`).
- В `app.js` сделать общий helper для POST (например `apiFetch`), который читает meta-тег и добавляет `X-CSRF-Token` только для небезопасных методов; перевести на него 5 POST-вызовов:
  - `/api/run`;
  - `/api/letsplay/run`;
  - `/api/settings`;
  - `/api/researches/{id}/processed`;
  - `/api/researches-letsplay/{id}/processed`.
- GET-запросы и `EventSource('/api/activity/stream')` остаются без CSRF, Basic Auth браузер прикладывает автоматически.

### Конфиг

- В `config.example.yaml` добавить:

```yaml
web:
  host: 0.0.0.0
  port: 8000
  auth:
    username: admin
    password_hash: "<scrypt hash: python -m web.auth hash>"
    realm: "Metacritic Research"
    csrf_secret: "<python -m web.auth secret>"
```

- В локальный `config.yaml` внести реальные значения; файл остаётся вне git.
- В `config_factory.py` добавить тестовую секцию `web.auth` с тестовыми `username`, `password_hash`, `realm`, `csrf_secret`; plaintext тестового пароля хранить только в тестовой константе, в YAML писать только хеш.

## 8. Адаптация существующих тестов без добавления новых

Авторизация в тестах остаётся включённой; отдельного обходного режима нет. Новые интеграционные тесты в этот заход не добавляем.

- `tests/integration/new_game/data/config_factory.py`:
  - тестовая секция `web.auth`;
  - константы тестового `username/password` и `csrf_secret`;
  - хеш пароля вычисляется заранее или через `web.auth.hash_password`, в YAML попадает только хеш.
- `tests/integration/new_game/clients/api_client.py`:
  - `ApiTestClient` получает тестовые логин/пароль и один раз добавляет Basic-заголовок в `TestClient`;
  - для POST/PUT/PATCH/DELETE добавляет `X-CSRF-Token` (получает через защищённый `GET /api/auth/csrf` или helper);
  - методы `post_run`, `post`, `get` продолжают работать без изменения сигнатур;
  - `get`/`post` не ломают тесты, где проверяются статусы `200/409/500`.
- `tests/integration/new_game/clients/ui_browser.py`:
  - `UiBrowser` принимает `http_credentials: dict | None`;
  - в `start()` передаёт их в `browser.new_context(http_credentials=...)`;
  - браузер автоматически отправляет Basic Auth для страницы, `fetch` и `EventSource`.
- `tests/integration/new_game/conftest.py`:
  - `api_client` и `ui_browser` берут тестовые креды из конфига/констант и передают в клиенты;
  - `HarnessPopenLauncher`, `worker_runner`, `worker_entry`, `research_worker` не меняются: воркеры веб-авторизацию не используют.
- `tests/unit/agent/test_web_run_api.py` и `test_web_context.py` не меняются: они вызывают функции/сервисы напрямую, минуя middleware.
- `tests/unit/agent/test_web_templates.py` — проверить рендер `game_card.html` с новым meta-тегом; при необходимости добавить `csrf_token` в тестовый Jinja-env.
- `test_a01_run.py`, `test_a04_a06_redis_down.py`, `test_a05_redis_faults.py`, `test_a07_kill_restart.py`, `test_a09_worker.py`, `test_a11_lock_ui_db.py`, `test_a01_exact_positive.py` используют существующие фикстуры; после правки `ApiTestClient`/`UiBrowser` отдельные изменения в них не требуются.

## 9. Обработанные риски

- **Порядок middleware:** Starlette `1.10.0` вставляет новый middleware в начало списка, а стек собирает лениво при первом запросе; регистрация auth в конце `web/app.py` делает его внешним для `no_cache_static`, `StaticFiles` и FastAPI-роутов. Регистрация до первого запроса исключает `RuntimeError`.
- **Динамический конфиг:** `api_client`/`ui_browser` подменяют `CONFIG_PATH`; провайдер с кешем по `(path, mtime_ns, size)` гарантирует чтение актуального временного YAML после `save_config`.
- **Fail-closed:** отсутствие/битый `web.auth` даёт ошибку в `main.py`/`lifespan` и `503` из middleware; открытого режима нет.
- **SSE:** auth-middleware — чистый ASGI-класс, не `BaseHTTPMiddleware`; поток `/api/activity/stream` не буферизуется. Проверка Basic Auth и CSRF происходит до вызова FastAPI.
- **Jinja unit-тест:** `game_card.html` наследует `base.html`; чтобы не сломать отдельный Jinja-env в `test_web_templates.py`, используется проверка `csrf_token is defined` в шаблоне и/или обновление helper.
- **CSRF + Basic Auth:** 5 POST-вызовов в `app.js` переведены на helper с `X-CSRF-Token`; middleware проверяет токен и same-origin Origin/Referer; GET/HEAD/OPTIONS не требуют CSRF.
- **Тестовые клиенты:** все веб-интеграционные тесты `New_game` идут через `ApiTestClient`/`UiBrowser`; правки централизованные, без изменения каждого теста.
- **Юнит-тесты API:** прямые вызовы функций FastAPI не проходят middleware и остаются рабочими.
- **HTTPS:** Basic Auth по HTTP передаёт пароль в base64; наружу приложение публикуется только через HTTPS (TLS на `uvicorn` или на внешней платформе/балансировщике).

## 10. Порядок работ

1. Описать секцию `web.auth` в `config.example.yaml` и тестовом конфиге.
2. Реализовать `web/auth.py`: настройки, hash/verify, парсинг Basic, CSRF, ASGI-middleware, провайдер конфига, CLI.
3. Подключить middleware в `web/app.py`, добавить `csrf_token` в Jinja и `GET /api/auth/csrf`; добавить валидацию в `lifespan` и `main.py`.
4. Добавить meta-тег в `base.html` и CSRF-helper/заголовок во все POST в `app.js`.
5. Обновить README и локальный `config.yaml` (вне git).
6. Адаптировать `config_factory.py`, `ApiTestClient`, `UiBrowser`, `conftest.py` и при необходимости `test_web_templates.py`.
7. Проверить существующий набор `New_game` с включённой авторизацией; новые интеграционные тесты авторизации выполнить отдельным этапом после реализации.

## 11. Обязательное условие публикации

Basic Auth по HTTP передаёт пароль в base64, поэтому наружу приложение можно публиковать только через HTTPS: TLS на `uvicorn` с сертификатом либо HTTPS на внешнем балансировщике/платформе. Иначе логин и пароль передаются открыто.
