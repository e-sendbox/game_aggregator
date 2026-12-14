from __future__ import annotations

import uuid

import pytest

from tests.integration.kafka.clients.admin import KafkaAdminClient
from tests.integration.kafka.clients.config import KafkaConnection
from tests.integration.kafka.data.credentials import Credentials, KafkaEnv


def pytest_collection_modifyitems(config, items):
    for item in items:
        if "tests/integration" in str(item.fspath):
            item.add_marker(pytest.mark.integration)


@pytest.fixture(scope="session")
def kafka_env() -> KafkaEnv:
    return KafkaEnv.from_env()


@pytest.fixture(scope="session")
def connection(kafka_env: KafkaEnv) -> KafkaConnection:
    return KafkaConnection(kafka_env.bootstrap_servers)


@pytest.fixture(scope="session")
def broker(connection: KafkaConnection, kafka_env: KafkaEnv) -> set[str]:
    admin = KafkaAdminClient(connection.admin_config(kafka_env.admin))
    try:
        return admin.list_topics(timeout=5.0)
    except Exception as exc:
        pytest.fail(
            "Redpanda недоступна на "
            f"{connection.bootstrap_servers}: {exc}. "
            "Подними её: docker compose up -d"
        )


@pytest.fixture(scope="session")
def run_id() -> str:
    return uuid.uuid4().hex[:12]


@pytest.fixture(scope="session")
def admin_credentials(kafka_env: KafkaEnv) -> Credentials:
    return kafka_env.admin


@pytest.fixture(scope="session")
def producer_credentials(kafka_env: KafkaEnv) -> Credentials:
    return kafka_env.producer


@pytest.fixture(scope="session")
def consumer_credentials(kafka_env: KafkaEnv) -> Credentials:
    return kafka_env.consumer


@pytest.fixture
def invalid_password_credentials(kafka_env: KafkaEnv) -> Credentials:
    return Credentials(kafka_env.producer.username, "wrong-password")


@pytest.fixture
def unknown_user_credentials(run_id: str) -> Credentials:
    return Credentials(f"unknown-{run_id}", "any-password")
