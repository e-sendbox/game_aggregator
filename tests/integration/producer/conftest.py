from __future__ import annotations

import uuid
from typing import Any, Callable

import pytest

from src.services.events_service import EventsService
from src.services.publisher_service import PublisherService

from .clients.admin import TopicAdmin
from .clients.config import (
    ProducerSettings,
    build_kafka_config,
    load_producer_settings,
)
from .clients.consumer import ProbeConsumer
from .clients.kafka_client import FaultKafkaClient
from .clients.proxy import FaultProxy
from .data.delivery_scripts import CheckScript, DeliveryScript
from .data.topics import (
    slugify_test_name,
    unique_group_name,
)
from .steps.consume import ProbeSteps
from .steps.publish import ProducerTestService
from .steps.topics import TopicSteps


@pytest.fixture(scope="session")
def settings() -> ProducerSettings:
    return load_producer_settings()


@pytest.fixture(scope="session")
def run_id() -> str:
    return uuid.uuid4().hex[:8]


@pytest.fixture(scope="session")
def admin(settings: ProducerSettings) -> TopicAdmin:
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
def fault_proxy(settings: ProducerSettings):
    proxy = FaultProxy(settings.bootstrap_servers)
    proxy.start()
    yield proxy
    proxy.stop()


@pytest.fixture
def probe(
    settings: ProducerSettings,
    admin: TopicAdmin,
    topics: TopicSteps,
    run_id: str,
    request: pytest.FixtureRequest,
):
    slug = slugify_test_name(request.node.name)
    consumer_config = build_kafka_config(settings, enabled=True)
    consumer = ProbeConsumer(
        consumer_config,
        group_id=unique_group_name(run_id, slug),
    )
    steps = ProbeSteps(consumer)
    yield steps
    steps.close()
    admin.delete_group(consumer.group_id)


@pytest.fixture
def make_producer(
    settings: ProducerSettings,
    topics: TopicSteps,
):
    created: list[ProducerTestService] = []

    def factory(
        *,
        topics_map: dict[str, str] | None = None,
        enabled: bool = True,
        delivery_timeout_seconds: float = 5.0,
        health_check_interval_seconds: float = 30.0,
        script: DeliveryScript | None = None,
        check_script: CheckScript | None = None,
        init_error: BaseException | None = None,
        password_override: str | None = None,
        bootstrap_servers: str | None = None,
        startup_timeout_seconds: float = 2.0,
        prime_available: bool = True,
        producer_config_overrides: dict[str, Any] | None = None,
    ) -> ProducerTestService:
        mapping = (
            dict(topics_map)
            if topics_map is not None
            else topics.default_mapping()
        )
        config = build_kafka_config(
            settings,
            topics=mapping,
            enabled=enabled,
            delivery_timeout_seconds=delivery_timeout_seconds,
            health_check_interval_seconds=health_check_interval_seconds,
            password_override=password_override,
            bootstrap_servers=bootstrap_servers,
            startup_timeout_seconds=startup_timeout_seconds,
        )
        kafka_client = FaultKafkaClient(
            config,
            delivery_script=script,
            check_script=check_script,
            init_error=init_error,
            producer_config_overrides=producer_config_overrides,
        )
        if enabled and prime_available:
            kafka_client.status.mark_available()
        events = EventsService(mapping)
        errors: list[str] = []
        publisher = PublisherService(
            config,
            kafka_client,
            events,
            error_callback=errors.append,
        )
        service = ProducerTestService(
            config=config,
            kafka_client=kafka_client,
            events_service=events,
            publisher=publisher,
            errors=errors,
        )
        created.append(service)
        return service

    yield factory
    for service in reversed(created):
        service.close()


@pytest.fixture
def producer(make_producer: Callable[..., ProducerTestService]):
    return make_producer()
