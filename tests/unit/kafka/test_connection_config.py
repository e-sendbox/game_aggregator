from __future__ import annotations

from tests.integration.kafka.clients.config import KafkaConnection
from tests.integration.kafka.data.credentials import Credentials
from tests.integration.kafka.data.topics import TopicSpec


def test_producer_config_contains_sasl_and_required_settings():
    connection = KafkaConnection("localhost:19092")
    config = connection.producer_config(Credentials("producer", "secret"))

    assert config["bootstrap.servers"] == "localhost:19092"
    assert config["security.protocol"] == "SASL_PLAINTEXT"
    assert config["sasl.mechanism"] == "SCRAM-SHA-256"
    assert config["sasl.username"] == "producer"
    assert config["sasl.password"] == "secret"
    assert config["acks"] == "all"
    assert config["enable.idempotence"] is True
    assert config["linger.ms"] == 10
    assert config["compression.type"] == "zstd"


def test_consumer_config_uses_manual_commit_and_group():
    connection = KafkaConnection("localhost:19092")
    config = connection.consumer_config(Credentials("consumer", "secret"), "test-group")

    assert config["group.id"] == "test-group"
    assert config["auto.offset.reset"] == "earliest"
    assert config["enable.auto.commit"] is False


def test_no_credentials_switch_to_plaintext():
    connection = KafkaConnection("localhost:19092")
    config = connection.admin_config(None)

    assert config["security.protocol"] == "PLAINTEXT"
    assert "sasl.username" not in config


def test_topic_defaults_match_telemetry_profile():
    spec = TopicSpec("test.topic")

    assert spec.partitions == 2
    assert spec.replication_factor == 1
    assert spec.config["cleanup.policy"] == "delete"
    assert spec.config["compression.type"] == "zstd"
    assert spec.config["retention.ms"] == "172800000"
    assert spec.config["min.insync.replicas"] == "1"
