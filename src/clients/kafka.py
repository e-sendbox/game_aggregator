from __future__ import annotations

import os
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Mapping

from confluent_kafka import Consumer, Producer
from confluent_kafka.admin import AdminClient

APP_ROOT = Path(__file__).resolve().parents[2]

DEFAULT_TOPICS = {
    "runs": "telemetry.runs",
    "game_cards": "telemetry.game_cards",
    "comments": "telemetry.comments",
    "analyses": "telemetry.analyses",
    "letsplays": "telemetry.letsplays",
    "errors": "telemetry.errors",
}


def _read_env_file(path: Path | str) -> dict[str, str]:
    path = Path(path)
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


def _env_value(
    name: str,
    environ: Mapping[str, str] | None = None,
    env_file: Path | None = None,
) -> str | None:
    env = os.environ if environ is None else environ
    value = env.get(name)
    if value:
        return value
    file_values = _read_env_file(env_file or APP_ROOT / ".env")
    return file_values.get(name) or None


@dataclass(frozen=True)
class KafkaConfig:
    enabled: bool = False
    bootstrap_servers: str = "localhost:19092"
    client_id: str = "metacritic-research"
    consumer_group: str = "metacritic-live-log"
    security_enabled: bool = True
    mechanism: str = "SCRAM-SHA-256"
    username: str = field(default="", repr=False)
    password: str = field(default="", repr=False)
    topics: dict[str, str] = field(default_factory=lambda: dict(DEFAULT_TOPICS))
    startup_timeout: float = 2.0
    retry_interval: float = 5.0
    delivery_timeout_seconds: float = 5.0
    health_check_interval_seconds: float = 30.0
    consumer_auto_offset_reset: str = "earliest"
    consumer_order_window_ms: int = 300

    @classmethod
    def from_app_config(
        cls,
        config: dict[str, Any] | None,
        *,
        environ: Mapping[str, str] | None = None,
        env_file: Path | None = None,
    ) -> "KafkaConfig":
        broker = (config or {}).get("broker") or {}
        security = broker.get("security") or {}
        enabled = bool(broker.get("enabled", False))
        security_enabled = bool(security.get("enabled", True))
        username_env = security.get("username_env") or "REDPANDA_ADMIN_USER"
        password_env = security.get("password_env") or "REDPANDA_ADMIN_PASSWORD"
        username = _env_value(username_env, environ, env_file) or ""
        password = _env_value(password_env, environ, env_file) or ""
        if enabled and security_enabled and (not username or not password):
            raise ValueError(
                f"Kafka credentials are not set: {username_env}/{password_env}"
            )
        topics = dict(DEFAULT_TOPICS)
        raw_topics = broker.get("topics") or {}
        if isinstance(raw_topics, dict):
            for key, value in raw_topics.items():
                if value:
                    topics[str(key)] = str(value)
        return cls(
            enabled=enabled,
            bootstrap_servers=str(
                broker.get("bootstrap_servers", "localhost:19092")
            ),
            client_id=str(broker.get("client_id", "metacritic-research")),
            consumer_group=str(
                broker.get("consumer_group", "metacritic-live-log")
            ),
            security_enabled=security_enabled,
            mechanism=str(security.get("mechanism", "SCRAM-SHA-256")),
            username=username,
            password=password,
            topics=topics,
            startup_timeout=float(broker.get("startup_timeout_seconds", 2.0)),
            retry_interval=float(broker.get("retry_interval_seconds", 5.0)),
            delivery_timeout_seconds=float(
                broker.get("delivery_timeout_seconds", 5.0)
            ),
            health_check_interval_seconds=float(
                broker.get("health_check_interval_seconds", 30.0)
            ),
            consumer_auto_offset_reset=str(
                broker.get("consumer_auto_offset_reset", "earliest")
            ),
            consumer_order_window_ms=max(
                0, int(broker.get("consumer_order_window_ms", 300))
            ),
        )

    def client_config(self, *, client_id: str | None = None) -> dict[str, Any]:
        config: dict[str, Any] = {
            "bootstrap.servers": self.bootstrap_servers,
            "client.id": client_id or self.client_id,
            "log_level": 0,
        }
        if self.security_enabled:
            config.update(
                {
                    "security.protocol": "SASL_PLAINTEXT",
                    "sasl.mechanism": self.mechanism,
                    "sasl.username": self.username,
                    "sasl.password": self.password,
                }
            )
        else:
            config["security.protocol"] = "PLAINTEXT"
        return config

    def producer_config(self, **overrides: Any) -> dict[str, Any]:
        config = self.client_config(client_id=f"{self.client_id}-producer")
        config.update(
            {
                "acks": "all",
                "enable.idempotence": True,
                "linger.ms": 10,
                "sticky.partitioning.linger.ms": 0,
                "message.timeout.ms": max(
                    1, int(round(self.delivery_timeout_seconds * 1000))
                ),
            }
        )
        config.update(overrides)
        return config

    def consumer_config(
        self,
        *,
        group_id: str | None = None,
        auto_offset_reset: str = "latest",
        **overrides: Any,
    ) -> dict[str, Any]:
        config = self.client_config(client_id=f"{self.client_id}-consumer")
        config.update(
            {
                "group.id": group_id or self.consumer_group,
                "enable.auto.commit": False,
                "auto.offset.reset": auto_offset_reset,
                "session.timeout.ms": 6000,
                "heartbeat.interval.ms": 2000,
                "max.poll.interval.ms": 30000,
                "fetch.wait.max.ms": 50,
            }
        )
        config.update(overrides)
        return config


def load_kafka_config(
    config: dict[str, Any] | None,
    *,
    environ: Mapping[str, str] | None = None,
    env_file: Path | None = None,
) -> KafkaConfig:
    return KafkaConfig.from_app_config(
        config, environ=environ, env_file=env_file
    )


@dataclass(frozen=True)
class KafkaCheckResult:
    available: bool
    error_name: str | None = None
    error_code: int | None = None
    error_text: str | None = None


def error_details(err: object) -> tuple[str | None, int | None, str]:
    candidate = err
    if isinstance(err, BaseException) and err.args:
        first = err.args[0]
        if hasattr(first, "name") or hasattr(first, "code"):
            candidate = first
    name = None
    if hasattr(candidate, "name"):
        try:
            name = str(candidate.name())
        except Exception:
            name = None
    code = None
    if hasattr(candidate, "code"):
        try:
            value = candidate.code()
            code = int(value) if value is not None else None
        except Exception:
            code = None
    if name is None:
        name = type(candidate).__name__
    return name, code, str(err)


class KafkaStatus:
    def __init__(self, enabled: bool) -> None:
        self._enabled = enabled
        self._available = False
        self._last_error: str | None = None
        self._last_check_at: float | None = None
        self._lock = threading.Lock()

    @property
    def enabled(self) -> bool:
        return self._enabled

    @property
    def available(self) -> bool:
        with self._lock:
            return self._available

    def mark_available(self) -> None:
        with self._lock:
            self._available = True
            self._last_error = None
            self._last_check_at = time.time()

    def mark_unavailable(self, error: object) -> None:
        with self._lock:
            self._available = False
            self._last_error = str(error)[:500]
            self._last_check_at = time.time()

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            return {
                "enabled": self._enabled,
                "available": self._available,
                "last_error": self._last_error,
                "last_check_at": self._last_check_at,
            }


class KafkaClient:
    def __init__(self, config: KafkaConfig) -> None:
        self.config = config
        self.status = KafkaStatus(config.enabled)
        self._check_lock = threading.Lock()
        self._last_attempt = 0.0

    def _admin_config(self) -> dict[str, Any]:
        config = self.config.client_config(client_id=f"{self.config.client_id}-admin")
        config["log_level"] = 0
        return config

    def check(self, timeout: float | None = None) -> KafkaCheckResult:
        if not self.config.enabled:
            return KafkaCheckResult(
                available=False,
                error_name="BROKER_DISABLED",
                error_text="broker is disabled",
            )
        effective_timeout = timeout or self.config.startup_timeout
        try:
            admin = AdminClient(self._admin_config())
            admin.list_topics(timeout=effective_timeout)
            self.status.mark_available()
            return KafkaCheckResult(available=True)
        except Exception as exc:
            error_name, error_code, error_text = error_details(exc)
            self.status.mark_unavailable(error_text)
            return KafkaCheckResult(
                available=False,
                error_name=error_name,
                error_code=error_code,
                error_text=error_text,
            )

    def ensure_available(self) -> bool:
        if not self.config.enabled:
            return False
        if self.status.available:
            return True
        now = time.monotonic()
        with self._check_lock:
            if self.status.available:
                return True
            if now - self._last_attempt < self.config.retry_interval:
                return False
            self._last_attempt = now
        return self.check(timeout=self.config.startup_timeout).available

    def create_producer(self, **overrides: Any) -> Producer:
        return Producer(self.config.producer_config(**overrides))

    def create_consumer(self, **overrides: Any) -> Consumer:
        return Consumer(self.config.consumer_config(**overrides))
