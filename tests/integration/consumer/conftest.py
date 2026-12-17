from __future__ import annotations

import socket
import uuid
from typing import Callable

import pytest

from src.services.events_service import EventsService

from .clients.admin import TopicAdmin
from .clients.config import (
    ConsumerSettings,
    TEST_PROXY_PORT,
    TEST_PROXY_UPSTREAM,
    build_kafka_config,
    load_consumer_settings,
)
from .clients.producer import TestProducer
from .clients.proxy import FaultProxy
from .clients.security import RedpandaSecurityAdmin
from .data.topics import slugify_test_name
from .steps.consumer import ConsumerTestService
from .steps.offsets import OffsetSteps
from .steps.publish import PublishSteps
from .steps.topics import TopicSteps


@pytest.fixture(scope="session")
def settings() -> ConsumerSettings:
    return load_consumer_settings()


@pytest.fixture(scope="session")
def run_id() -> str:
    return uuid.uuid4().hex[:8]


@pytest.fixture(scope="session")
def admin(settings: ConsumerSettings) -> TopicAdmin:
    config = build_kafka_config(settings, enabled=True)
    client = TopicAdmin(config)
    try:
        client.check_connection(timeout=5.0)
    except Exception as exc:
        pytest.fail(
            "Redpanda недоступна на "
            f"{settings.bootstrap_servers}: {exc}. "
            "Подними её: docker compose up -d"
        )
    return client


@pytest.fixture
def topics(
    admin: TopicAdmin,
    run_id: str,
    request: pytest.FixtureRequest,
):
    steps = TopicSteps(
        admin,
        run_id,
        slugify_test_name(request.node.name),
    )
    yield steps
    steps.cleanup()


@pytest.fixture
def events(topics: TopicSteps) -> EventsService:
    return EventsService(topics.all())


@pytest.fixture
def producer(settings: ConsumerSettings):
    config = build_kafka_config(
        settings,
        enabled=True,
        client_id="consumer-integration-producer",
    )
    test_producer = TestProducer(config)
    yield test_producer
    test_producer.close()


@pytest.fixture
def publish(
    producer: TestProducer,
    topics: TopicSteps,
    events: EventsService,
) -> PublishSteps:
    return PublishSteps(producer, topics, events)


@pytest.fixture
def offsets(admin: TopicAdmin) -> OffsetSteps:
    return OffsetSteps(admin)


@pytest.fixture
def make_consumer(settings: ConsumerSettings, topics: TopicSteps):
    created: list[ConsumerTestService] = []

    def factory(
        *,
        enabled: bool = True,
        username_override: str | None = None,
        password_override: str | None = None,
        bootstrap_servers: str | None = None,
        group_id: str | None = None,
        consumer_order_window_ms: int = 50,
        consumer_auto_offset_reset: str = "earliest",
        retry_interval: float = 0.1,
        startup_timeout_seconds: float = 2.0,
        buffer_size: int = 500,
    ) -> ConsumerTestService:
        mapping = topics.all()
        config = build_kafka_config(
            settings,
            topics=mapping,
            enabled=enabled,
            consumer_group=group_id or topics.group_id,
            username_override=username_override,
            password_override=password_override,
            bootstrap_servers=bootstrap_servers,
            consumer_auto_offset_reset=consumer_auto_offset_reset,
            consumer_order_window_ms=consumer_order_window_ms,
            retry_interval=retry_interval,
            startup_timeout_seconds=startup_timeout_seconds,
        )
        service = ConsumerTestService(
            config,
            EventsService(mapping),
            buffer_size=buffer_size,
        )
        created.append(service)
        return service

    yield factory
    for service in reversed(created):
        service.stop()


@pytest.fixture
def security_admin(settings: ConsumerSettings) -> RedpandaSecurityAdmin:
    return RedpandaSecurityAdmin(settings)


@pytest.fixture
def make_auth_user(
    security_admin: RedpandaSecurityAdmin,
    topics: TopicSteps,
):
    created: list[str] = []

    def factory():
        username = f"consumer-auth-{uuid.uuid4().hex[:12]}"
        password = f"pw-{uuid.uuid4().hex}"
        security_admin.create_user(username, password)
        security_admin.grant_consumer_access(
            username,
            topic_prefix=topics.topic_prefix,
            group_id=topics.group_id,
        )
        created.append(username)
        return username, password

    yield factory
    for username in created:
        security_admin.revoke_principal(username)
        security_admin.delete_user(username)


@pytest.fixture
def consumer(make_consumer: Callable[..., ConsumerTestService]):
    return make_consumer()


@pytest.fixture
def fault_proxy(settings: ConsumerSettings):
    try:
        probe = socket.create_connection(("127.0.0.1", 29093), timeout=1.0)
        probe.close()
    except OSError as exc:
        pytest.fail(
            "Тестовый listener Redpanda на 127.0.0.1:29093 недоступен: "
            f"{exc}. Запусти тестовый режим: "
            "docker compose -f docker-compose.yml "
            "-f docker-compose.test.yml up -d"
        )
    proxy = FaultProxy(
        TEST_PROXY_UPSTREAM,
        listen_port=TEST_PROXY_PORT,
    )
    try:
        proxy.start()
    except OSError as exc:
        pytest.fail(
            f"Не удалось поднять FaultProxy на 127.0.0.1:{TEST_PROXY_PORT}: "
            f"{exc}"
        )
    yield proxy
    proxy.stop()
