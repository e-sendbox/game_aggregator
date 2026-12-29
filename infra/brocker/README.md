# Redpanda: локальный брокер телеметрии

Вспомогательные артефакты брокера живут здесь. Сам `docker-compose.yml` — в корне проекта.
Здесь лежат `Dockerfile`, `init-auth.sh` и `init-topics.sh`: тонкий образ на базе Redpanda, который при старте
через `post_start`-hook приводит кластер к нужному состоянию: создаёт SASL-пользователей, ACL и топики.
Отдельного one-shot контейнера для этого нет; host-скрипты и JRE не нужны.

## Требования

- Docker Desktop с Docker Compose v2 (в проекте проверено на Docker 28 / Compose 2.40).
- Свободная память: брокеру выделено ~1 ГБ; Console по умолчанию выключена.
- Свободные порты `19092`, `9644`, `8080` (или переопредели их через env).

## Пароли

SASL-пароли живут в `.env` в корне проекта. Скопируй шаблон и задай свои значения:

```bash
cp .env.example .env
# отредактируй .env: REDPANDA_ADMIN_PASSWORD, REDPANDA_PRODUCER_PASSWORD,
# REDPANDA_CONSUMER_PASSWORD
```

`.env` игнорируется git. `docker compose` читает его автоматически.

Для ручных команд `rpk` загрузи переменные в текущий shell:

```bash
set -a; source .env; set +a
```

## Быстрый старт

```bash
# Redpanda: собирает образ и создаёт пользователей, ACL и топики через post_start
docker compose up -d --build

# Проверка
docker compose ps
docker compose exec -T redpanda rpk cluster health
docker compose exec -T redpanda rpk security user list
docker compose exec -T redpanda \
  rpk -X user=admin -X pass="${REDPANDA_ADMIN_PASSWORD}" -X sasl.mechanism=SCRAM-SHA-256 \
  acl list
docker compose exec -T redpanda \
  rpk -X user=admin -X pass="${REDPANDA_ADMIN_PASSWORD}" -X sasl.mechanism=SCRAM-SHA-256 \
  topic list

# Console (опционально, профиль console)
docker compose --profile console up -d
# http://localhost:8080

# Kafka CLI (опционально, профиль tools)
# перед командами создай /tmp/client.properties — см. раздел «Kafka CLI»
docker compose --profile tools up -d kafka-cli
```

Остановка:

```bash
docker compose down                     # redpanda, данные сохранить
docker compose --profile console down   # остановить всё, включая Console
docker compose --profile tools down     # остановить всё, включая Kafka CLI
docker compose down -v                  # полный сброс демо-данных (volume удаляется)
```

Если Console или Kafka CLI запускались с профилем, `docker compose down` без профиля их не остановит:
используй соответствующий профиль в `down` или `docker compose stop console kafka-cli`.

## Порты и listeners

| Порт | Назначение |
|---|---|
| `19092` | Kafka API для приложения на хосте (external listener) |
| `9644` | Redpanda Admin API |
| `8080` | Redpanda Console (только с профилем `console`) |
| `9092` | Kafka API внутри Docker-сети (internal listener, наружу не публикуется) |

Приложение на хосте подключается к `localhost:19092`. Контейнеры (`console`, `kafka-cli`)
ходят на `redpanda:9092`.

Переопределение портов/версий — через переменные окружения Compose:

```bash
REDPANDA_VERSION=v26.3.1 \
CONSOLE_VERSION=v3.15.0 \
REDPANDA_KAFKA_PORT=19092 \
REDPANDA_ADMIN_PORT=9644 \
REDPANDA_CONSOLE_PORT=8080 \
docker compose up -d --build
```

Если меняешь `REDPANDA_KAFKA_PORT`, поменяй и `broker.bootstrap_servers` в `config.yaml`.

### Тестовый режим с прокси-контуром

Для интеграционных тестов консьюмера, которым нужна временная недоступность брокера, есть два режима запуска.

Обычный/боевой режим — тестового listener нет:

```bash
docker compose up -d
```

Тестовый режим — дополнительно поднимается listener `testproxy` на `29093`, который анонсирует
клиентам адрес прокси `localhost:29092`. Штатные `9092` и `19092` продолжают работать:

```bash
docker compose -f docker-compose.yml -f docker-compose.test.yml up -d
```

В тестовом режиме pytest-фикстура поднимает `FaultProxy` на `127.0.0.1:29092` и проксирует его
в `127.0.0.1:29093`. Выключить тестовый режим и вернуться к обычному:

```bash
docker compose -f docker-compose.yml -f docker-compose.test.yml stop redpanda
docker compose up -d --force-recreate redpanda
```

`down` без `-v` данные Redpanda сохраняет.

## Авторизация

Kafka API защищён SASL/SCRAM. Пользователи и ACL создаются хуком `init-auth.sh` при старте.

Пользователи и пароли задаются в `.env`:

- `admin` — суперюзер;
- `producer` — запись в `test.*`;
- `consumer` — чтение `test.*` и группы `test-*`.

Имена пользователей можно переопределить через `REDPANDA_*_USER`, пароли — через
`REDPANDA_*_PASSWORD` (см. `.env.example`).

ACL:

- `producer`: `write`, `describe` на `test.` (prefixed);
- `consumer`: `read`, `describe` на `test.` и `read`, `describe` на группу `test-` (prefixed);
- `telemetry.*` тестовым пользователям недоступны; доступ есть только у `admin`.

Команды `rpk` к Kafka API выполняются с кредами admin:

```bash
docker compose exec -T redpanda \
  rpk -X user=admin -X pass="${REDPANDA_ADMIN_PASSWORD}" -X sasl.mechanism=SCRAM-SHA-256 \
  topic list
```

`rpk cluster health` идёт через Admin API и работает без авторизации.

## Топики

Создаются скриптом `init-topics.sh`, который вшит в образ и запускается через `post_start`
после старта контейнера `redpanda`. Скрипт сам ждёт готовности кластера, затем выполняет
`rpk topic create ... --if-not-exists`; повторный запуск безопасен.

| Топик | Партиции | RF | Retention |
|---|---:|---:|---|
| `telemetry.runs` | 2 | 1 | 2 дня |
| `telemetry.game_cards` | 2 | 1 | 2 дня |
| `telemetry.comments` | 2 | 1 | 2 дня |
| `telemetry.analyses` | 2 | 1 | 2 дня |
| `telemetry.letsplays` | 2 | 1 | 2 дня |
| `telemetry.errors` | 2 | 1 | 3 дня |

Проверка конфигурации топика:

```bash
docker compose exec -T redpanda \
  rpk -X user=admin -X pass="${REDPANDA_ADMIN_PASSWORD}" -X sasl.mechanism=SCRAM-SHA-256 \
  topic describe telemetry.runs
```

`post_start` — lifecycle-hook Compose (нужен Compose ≥ 2.30; в проекте 2.40). Он запускается
после старта контейнера, но до-/во время healthcheck, поэтому `init-topics.sh` сам ждёт
`rpk cluster health`. Вывод hook может не попадать в `docker compose logs redpanda`;
проверять результат лучше по списку топиков:

```bash
docker compose exec -T redpanda \
  rpk -X user=admin -X pass="${REDPANDA_ADMIN_PASSWORD}" -X sasl.mechanism=SCRAM-SHA-256 \
  topic list
```

Перезапустить создание топиков вручную (идемпотентно):

```bash
docker compose exec -T redpanda /usr/local/bin/init-topics.sh
```

После изменения `Dockerfile` или `init-topics.sh` образ нужно пересобрать:

```bash
docker compose up -d --build redpanda
```

## Dockerfile и hook

`infra/brocker/Dockerfile` — тонкая надстройка над `redpandadata/redpanda`:

```dockerfile
ARG REDPANDA_VERSION=v26.3.1
FROM redpandadata/redpanda:${REDPANDA_VERSION}
COPY --chmod=0755 init-topics.sh /usr/local/bin/init-topics.sh
```

В compose сервис `redpanda` собирается из этого Dockerfile и получает hook:

```yaml
post_start:
  - command: ["/usr/local/bin/init-topics.sh"]
```

Это не отдельный контейнер: скрипт выполняется внутри уже запущенного брокера. Официальный
entrypoint Redpanda не переопределяется, поэтому lifecycle/сигналы брокера не ломаются.

## Smoke-тест

```bash
docker compose exec -T redpanda \
  rpk -X user=admin -X pass="${REDPANDA_ADMIN_PASSWORD}" -X sasl.mechanism=SCRAM-SHA-256 \
  topic create test.smoke -p 2 -r 1 --if-not-exists

echo '{"event_type":"smoke.test","message":"hello"}' | \
  docker compose exec -T redpanda \
  rpk -X user=admin -X pass="${REDPANDA_ADMIN_PASSWORD}" -X sasl.mechanism=SCRAM-SHA-256 \
  topic produce test.smoke

docker compose exec -T redpanda \
  rpk -X user=admin -X pass="${REDPANDA_ADMIN_PASSWORD}" -X sasl.mechanism=SCRAM-SHA-256 \
  topic consume test.smoke --num 1
```

Или открой Console (`--profile console`) и посмотри сообщение в топике.

## Kafka CLI (опционально)

Это отдельный контейнер `kafka-cli` под профилем `tools`, а не тот же контейнер Redpanda:
в образе брокера нет Java/Kafka CLI. Внутри `apache/kafka:3.9.1` есть те же скрипты
`/opt/kafka/bin/*` и JRE, поэтому на хост Java ставить не нужно. Копия Kafka-дистрибутива
в репозитории не нужна и не хранится.

```bash
# поднять инструментальный контейнер (JVM запускается только на время команды)
docker compose --profile tools up -d kafka-cli

# properties для SASL: создаётся внутри контейнера
docker compose exec -T kafka-cli sh -c "cat > /tmp/client.properties <<EOF
security.protocol=SASL_PLAINTEXT
sasl.mechanism=SCRAM-SHA-256
sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required username=\"${REDPANDA_ADMIN_USER}\" password=\"${REDPANDA_ADMIN_PASSWORD}\";
EOF"

# топики
docker compose exec kafka-cli /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server redpanda:9092 --command-config /tmp/client.properties --list

# consumer groups
docker compose exec kafka-cli /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server redpanda:9092 --command-config /tmp/client.properties --list

# чтение топика
docker compose exec kafka-cli /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server redpanda:9092 --command-config /tmp/client.properties \
  --topic telemetry.runs --from-beginning
```

One-shot вариант требует смонтировать properties-файл с SASL; проще использовать постоянный `kafka-cli` из примера выше.

Особенности:

- bootstrap передаётся командой `--bootstrap-server redpanda:9092`; env-переменной для него нет;
- `KAFKA_HEAP_OPTS` в compose ограничен `-Xms64m -Xmx256m`, чтобы не есть лишнюю память;
- версия CLI — `KAFKA_CLI_VERSION` (по умолчанию `3.9.1`);
- `kafka-cli` не публикует портов и не хранит данных;
- команды `kafka-server-start`, `zookeeper-*`, `kafka-metadata-shell`, `kafka-dump-log`
  для Redpanda неприменимы; для простых операций можно использовать `rpk` в контейнере `redpanda`.

## Конфигурация приложения

В `config.example.yaml` (и локальном `config.yaml`) секция:

```yaml
broker:
  enabled: false                 # этап 1: телеметрия ещё не пишется
  bootstrap_servers: localhost:19092
  client_id: metacritic-research
  consumer_group: metacritic-live-log
  security:
    enabled: true
    mechanism: SCRAM-SHA-256
    username_env: KAFKA_SASL_USERNAME
    password_env: KAFKA_SASL_PASSWORD
  topics:
    runs: telemetry.runs
    game_cards: telemetry.game_cards
    comments: telemetry.comments
    analyses: telemetry.analyses
    letsplays: telemetry.letsplays
    errors: telemetry.errors
```

Этап 1 не требует включения брокера: приложение работает как раньше. Включение
`broker.enabled` и отключение `activity.log` — этап 2 плана `plan/02_DevPlan2.md`.

## Troubleshooting

- **Healthcheck не зелёный** — `docker compose logs redpanda`, проверь память Docker Desktop
  и свободные порты (`ss -ltn | grep -E ':(19092|9644|8080)'`).
- **`Topic authorization failed`** — команда `rpk` к Kafka API запущена без кредов или у пользователя нет ACL.
  Используй `-X user=admin -X pass="${REDPANDA_ADMIN_PASSWORD}" -X sasl.mechanism=SCRAM-SHA-256`.
- **Console не подключается** — проверь `KAFKA_SASL_ENABLED`, `KAFKA_SASL_USERNAME`,
  `KAFKA_SASL_PASSWORD`, `KAFKA_SASL_MECHANISM` в сервисе `console`.
- **kafka-cli: ошибка аутентификации** — создай `/tmp/client.properties` и передай `--command-config`.
- **Сменил пароль в env** — существующие SCRAM-пользователи остаются в volume. Пересоздай кластер:
  `docker compose down -v && docker compose up -d --build`.
- **`init-auth` hook упал** — Compose покажет ошибку при `up`; выполни вручную:
  `docker compose exec -T redpanda /usr/local/bin/init-auth.sh`.
- **`init-topics` hook упал** — Compose покажет ошибку при `up`; чаще всего брокер не стал healthy
  за 60 секунд или занят порт. Исправь и выполни вручную (там будет полный вывод):
  `docker compose exec -T redpanda /usr/local/bin/init-topics.sh`.
- **Порт занят** — переопредели `REDPANDA_*_PORT` и обнови `broker.bootstrap_servers`.
- **Мало памяти** — не запускай профиль `console` постоянно; при необходимости останови
  другие контейнеры Docker Desktop. Брокеру оставлен лимит 1 ГБ (`--memory=1G`).
- **Нужен чистый старт** — `docker compose down -v && docker compose up -d --build`.

## Что лежит здесь

- `Dockerfile` — тонкий образ Redpanda со скриптами инициализации;
- `init-auth.sh` — создание SASL-пользователей и ACL после старта брокера;
- `init-topics.sh` — создание топиков после старта брокера;
- `README.md` — этот runbook.

Дополнительные артефакты добавляются только при реальной необходимости, чтобы не плодить
пустые конфиги:

- `redpanda.yaml` — если флагов брокера в compose станет слишком много;
- `console.yaml` — если env-переменных Console не хватит (schema registry, несколько кластеров);
- `bootstrap.yaml` — если SASL-настройки вынесут из compose;
- `certs/` — TLS (секреты в git не коммитим).

Данные брокера хранятся в named volume `redpanda-data`, не в репозитории.
