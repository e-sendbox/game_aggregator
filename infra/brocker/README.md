# Redpanda: локальный брокер телеметрии

Вспомогательные артефакты брокера живут здесь. Сам `docker-compose.yml` — в корне проекта.
Здесь лежат `Dockerfile` и `init-topics.sh`: тонкий образ на базе Redpanda, который при старте
через `post_start`-hook приводит кластер к нужному состоянию (создаёт топики). Отдельного
one-shot контейнера для этого нет; host-скрипты и JRE не нужны.

## Требования

- Docker Desktop с Docker Compose v2 (в проекте проверено на Docker 28 / Compose 2.40).
- Свободная память: брокеру выделено ~1 ГБ; Console по умолчанию выключена.
- Свободные порты `19092`, `9644`, `8080` (или переопредели их через env).

## Быстрый старт

```bash
# Redpanda: собирает образ и создаёт топики через post_start
docker compose up -d --build

# Проверка
docker compose ps
docker compose exec -T redpanda rpk cluster health
docker compose exec -T redpanda rpk topic list

# Console (опционально, профиль console)
docker compose --profile console up -d
# http://localhost:8080

# Kafka CLI (опционально, профиль tools)
docker compose --profile tools up -d kafka-cli
docker compose exec kafka-cli /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server redpanda:9092 --list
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
docker compose exec -T redpanda rpk topic describe telemetry.runs
```

`post_start` — lifecycle-hook Compose (нужен Compose ≥ 2.30; в проекте 2.40). Он запускается
после старта контейнера, но до-/во время healthcheck, поэтому `init-topics.sh` сам ждёт
`rpk cluster health`. Вывод hook может не попадать в `docker compose logs redpanda`;
проверять результат лучше по списку топиков:

```bash
docker compose exec -T redpanda rpk topic list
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
echo '{"event_type":"smoke.test","message":"hello"}' | \
  docker compose exec -T redpanda rpk topic produce telemetry.runs

docker compose exec -T redpanda rpk topic consume telemetry.runs --num 1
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

# топики
docker compose exec kafka-cli /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server redpanda:9092 --list

# consumer groups
docker compose exec kafka-cli /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server redpanda:9092 --list

# чтение топика
docker compose exec kafka-cli /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server redpanda:9092 --topic telemetry.runs --from-beginning
```

One-shot вариант без постоянного контейнера:

```bash
docker compose --profile tools run --rm \
  --entrypoint /opt/kafka/bin/kafka-topics.sh kafka-cli \
  --bootstrap-server redpanda:9092 --list
```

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
  topics:
    runs: telemetry.runs
    game_cards: telemetry.game_cards
    comments: telemetry.comments
    analyses: telemetry.analyses
    letsplays: telemetry.letsplays
    errors: telemetry.errors
```

Этап 1 не требует включения брокера: приложение работает как раньше. Включение
`broker.enabled` и отключение `activity.log` — этап 2 плана `plan/DevPlan2.md`.

## Troubleshooting

- **Healthcheck не зелёный** — `docker compose logs redpanda`, проверь память Docker Desktop
  и свободные порты (`ss -ltn | grep -E ':(19092|9644|8080)'`).
- **`init-topics` hook упал** — Compose покажет ошибку при `up`; чаще всего брокер не стал healthy
  за 60 секунд или занят порт. Исправь и выполни вручную (там будет полный вывод):
  `docker compose exec -T redpanda /usr/local/bin/init-topics.sh`.
- **Порт занят** — переопредели `REDPANDA_*_PORT` и обнови `broker.bootstrap_servers`.
- **Мало памяти** — не запускай профиль `console` постоянно; при необходимости останови
  другие контейнеры Docker Desktop. Брокеру оставлен лимит 1 ГБ (`--memory=1G`).
- **Нужен чистый старт** — `docker compose down -v && docker compose up -d`.

## Что лежит здесь

- `Dockerfile` — тонкий образ Redpanda со скриптом инициализации;
- `init-topics.sh` — создание топиков после старта брокера;
- `README.md` — этот runbook.

Дополнительные артефакты добавляются только при реальной необходимости, чтобы не плодить
пустые конфиги:

- `redpanda.yaml` — если флагов брокера в compose станет слишком много;
- `console.yaml` — если env-переменных Console не хватит (schema registry, несколько кластеров);
- `bootstrap.yaml` — при включении SASL/суперюзера;
- `certs/` — TLS/SASL (секреты в git не коммитим).

Данные брокера хранятся в named volume `redpanda-data`, не в репозитории.
