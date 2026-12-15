from __future__ import annotations

from tests.integration.kafka.clients.config import (
    BrokerSettings,
    base_config,
    consumer_config,
    producer_config,
)
from tests.integration.kafka.data.credentials import Credential, Credentials
from tests.integration.kafka.data.topics import TopicSpec


def make_settings() -> BrokerSettings:
    return BrokerSettings(
        bootstrap_servers="localhost:19092",
        credentials=Credentials(
            admin=Credential("admin", "admin-secret"),
            producer=Credential("producer", "secret"),
            consumer=Credential("consumer", "secret"),
        ),
    )


def test_producer_config_contains_sasl_and_required_settings():
    settings = make_settings()
    config = producer_config(settings.credentials.producer, settings)

    assert config["bootstrap.servers"] == "localhost:19092"
    assert config["security.protocol"] == "SASL_PLAINTEXT"
    assert config["sasl.mechanism"] == "SCRAM-SHA-256"
    assert config["sasl.username"] == "producer"
    assert config["sasl.password"] == "secret"
    assert config["acks"] == "all"
    assert config["enable.idempotence"] is True
    assert config["linger.ms"] == 10
    assert config["compression.type"] == "zstd"
    assert config["partitioner"] == "murmur2_random"


def test_consumer_config_uses_manual_commit_and_group():
    settings = make_settings()
    config = consumer_config(
        settings.credentials.consumer, settings, group_id="test-group"
    )

    assert config["group.id"] == "test-group"
    assert config["auto.offset.reset"] == "earliest"
    assert config["enable.auto.commit"] is False


def test_no_credentials_switch_to_plaintext():
    settings = make_settings()
    config = base_config(
        Credential("producer", "secret"), settings, with_sasl=False
    )

    assert config["security.protocol"] == "PLAINTEXT"
    assert "sasl.username" not in config


def test_topic_defaults_match_telemetry_profile():
    spec = TopicSpec("test.topic")

    assert spec.partitions == 2
    assert spec.replication_factor == 1
