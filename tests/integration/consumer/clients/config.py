from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path
from typing import Mapping

from src.clients.kafka import DEFAULT_TOPICS, KafkaConfig

PROJECT_ROOT = Path(__file__).resolve().parents[4]

TEST_PROXY_HOST = "127.0.0.1"
TEST_PROXY_PORT = 29092
TEST_PROXY_UPSTREAM = "127.0.0.1:29093"


def _read_env_file(path: Path) -> dict[str, str]:
    if not path.is_file():
        return {}
    values: dict[str, str] = {}
    for line in path.read_text(encoding="utf-8").splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("#") or "=" not in stripped:
            continue
        key, value = stripped.split("=", 1)
        values[key.strip()] = value.strip().strip('"').strip("'")
    return values


@dataclass(frozen=True)
class ConsumerSettings:
    bootstrap_servers: str
    username: str
    password: str


def load_consumer_settings(env_file: Path | None = None) -> ConsumerSettings:
    path = env_file or PROJECT_ROOT / ".env"
    file_values = _read_env_file(path)

    def pick(name: str, default: str | None = None) -> str:
        value = os.environ.get(name) or file_values.get(name)
        if value:
            return value
        if default is not None:
            return default
        raise RuntimeError(f"missing environment variable: {name}")

    return ConsumerSettings(
        bootstrap_servers=(
            os.environ.get("REDPANDA_BOOTSTRAP_SERVERS")
            or file_values.get("REDPANDA_BOOTSTRAP_SERVERS")
            or "localhost:19092"
        ),
        username=pick("REDPANDA_ADMIN_USER", "admin"),
        password=pick("REDPANDA_ADMIN_PASSWORD"),
    )


def build_kafka_config(
    settings: ConsumerSettings,
    *,
    topics: Mapping[str, str] | None = None,
    enabled: bool = True,
    consumer_group: str = "consumer-integration",
    username_override: str | None = None,
    password_override: str | None = None,
    bootstrap_servers: str | None = None,
    startup_timeout_seconds: float = 2.0,
    retry_interval: float = 0.1,
    consumer_auto_offset_reset: str = "earliest",
    consumer_order_window_ms: int = 50,
    client_id: str = "consumer-integration",
    delivery_timeout_seconds: float = 10.0,
) -> KafkaConfig:
    effective_topics = dict(DEFAULT_TOPICS)
    if topics:
        effective_topics.update(topics)
    return KafkaConfig(
        enabled=enabled,
        bootstrap_servers=(
            bootstrap_servers
            if bootstrap_servers is not None
            else settings.bootstrap_servers
        ),
        client_id=client_id,
        security_enabled=True,
        mechanism="SCRAM-SHA-256",
        username=(
            username_override
            if username_override is not None
            else settings.username
        ),
        password=(
            password_override
            if password_override is not None
            else settings.password
        ),
        topics=effective_topics,
        consumer_group=consumer_group,
        startup_timeout=startup_timeout_seconds,
        retry_interval=retry_interval,
        delivery_timeout_seconds=delivery_timeout_seconds,
        consumer_auto_offset_reset=consumer_auto_offset_reset,
        consumer_order_window_ms=consumer_order_window_ms,
    )
