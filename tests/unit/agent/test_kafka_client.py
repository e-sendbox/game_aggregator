from __future__ import annotations

import pytest
from confluent_kafka import KafkaError, KafkaException

from src.clients.kafka import (
    DEFAULT_TOPICS,
    KafkaCheckResult,
    KafkaClient,
    KafkaConfig,
    KafkaStatus,
    load_kafka_config,
)


class FakeAdmin:
    def __init__(self, error: Exception | None = None) -> None:
        self.error = error

    def list_topics(self, timeout=None):
        if self.error is not None:
            raise self.error
        return {}


def test_disabled_config_uses_defaults():
    config = load_kafka_config({})
    assert config.enabled is False
    assert config.topics == DEFAULT_TOPICS
    assert config.delivery_timeout_seconds == 5.0
    assert config.health_check_interval_seconds == 30.0
    assert config.consumer_auto_offset_reset == "earliest"
    assert config.consumer_order_window_ms == 300

    client = KafkaClient(config)
    check = client.check()
    assert isinstance(check, KafkaCheckResult)
    assert check.available is False
    assert check.error_name == "BROKER_DISABLED"
    assert client.ensure_available() is False
    snapshot = client.status.snapshot()
    assert snapshot["enabled"] is False
    assert snapshot["available"] is False


def test_enabled_config_reads_credentials_and_builds_sasl_configs():
    config_dict = {
        "broker": {
            "enabled": True,
            "bootstrap_servers": "broker:19092",
            "client_id": "app",
            "consumer_group": "app-live",
            "security": {
                "enabled": True,
                "mechanism": "SCRAM-SHA-256",
                "username_env": "APP_KAFKA_USER",
                "password_env": "APP_KAFKA_PASSWORD",
            },
            "topics": {"runs": "custom.runs"},
        }
    }
    config = load_kafka_config(
        config_dict,
        environ={"APP_KAFKA_USER": "admin", "APP_KAFKA_PASSWORD": "secret"},
    )
    assert config.enabled is True
    assert config.bootstrap_servers == "broker:19092"
    assert config.consumer_group == "app-live"
    assert config.topics["runs"] == "custom.runs"
    assert config.topics["errors"] == "telemetry.errors"

    producer = config.producer_config()
    assert producer["security.protocol"] == "SASL_PLAINTEXT"
    assert producer["sasl.mechanism"] == "SCRAM-SHA-256"
    assert producer["sasl.username"] == "admin"
    assert producer["sasl.password"] == "secret"
    assert producer["acks"] == "all"
    assert producer["message.timeout.ms"] == 5000

    consumer = config.consumer_config(group_id="test-group")
    assert consumer["group.id"] == "test-group"
    assert consumer["auto.offset.reset"] == "latest"
    assert consumer["enable.auto.commit"] is False


def test_enabled_config_requires_credentials():
    with pytest.raises(ValueError):
        load_kafka_config(
            {
                "broker": {
                    "enabled": True,
                    "security": {
                        "enabled": True,
                        "username_env": "MISSING_USER",
                        "password_env": "MISSING_PASSWORD",
                    },
                }
            },
            environ={},
            env_file="missing.env",
        )


def test_security_disabled_uses_plaintext():
    config = KafkaConfig.from_app_config(
        {"broker": {"enabled": False, "security": {"enabled": False}}}
    )
    client_config = config.client_config()
    assert client_config["security.protocol"] == "PLAINTEXT"
    assert "sasl.username" not in client_config


def test_status_marks_availability_and_error():
    status = KafkaStatus(enabled=True)
    status.mark_available()
    assert status.available is True
    assert status.snapshot()["last_error"] is None

    status.mark_unavailable("broker down")
    snapshot = status.snapshot()
    assert snapshot["available"] is False
    assert snapshot["last_error"] == "broker down"


def test_timeout_settings_are_configurable():
    config = KafkaConfig.from_app_config(
        {
            "broker": {
                "enabled": False,
                "security": {"enabled": False},
                "delivery_timeout_seconds": 0.5,
                "health_check_interval_seconds": 12.0,
                "consumer_auto_offset_reset": "latest",
                "consumer_order_window_ms": 50,
            }
        }
    )
    assert config.delivery_timeout_seconds == 0.5
    assert config.health_check_interval_seconds == 12.0
    assert config.consumer_auto_offset_reset == "latest"
    assert config.consumer_order_window_ms == 50
    assert config.producer_config()["message.timeout.ms"] == 500


def test_check_success_updates_status(monkeypatch):
    monkeypatch.setattr("src.clients.kafka.AdminClient", lambda _cfg: FakeAdmin())
    config = KafkaConfig(
        enabled=True,
        security_enabled=False,
        retry_interval=0.0,
    )
    client = KafkaClient(config)

    result = client.check()

    assert result.available is True
    assert result.error_name is None
    assert result.error_code is None
    assert result.error_text is None
    assert client.status.available is True
    assert client.status.snapshot()["last_error"] is None
    assert client.ensure_available() is True


def test_check_failure_returns_error_details(monkeypatch):
    error = KafkaException(KafkaError(KafkaError._ALL_BROKERS_DOWN))
    monkeypatch.setattr(
        "src.clients.kafka.AdminClient",
        lambda _cfg: FakeAdmin(error=error),
    )
    client = KafkaClient(KafkaConfig(enabled=True, security_enabled=False))

    result = client.check()

    assert result.available is False
    assert result.error_name == "_ALL_BROKERS_DOWN"
    assert result.error_code == -187
    assert result.error_text and "_ALL_BROKERS_DOWN" in result.error_text
    assert client.status.available is False
    assert client.status.snapshot()["last_error"] == result.error_text
