from __future__ import annotations

import time
from typing import Callable

import pytest

from tests.integration.kafka.clients.admin import KafkaAdmin
from tests.integration.kafka.clients.config import BrokerSettings, load_broker_settings
from tests.integration.kafka.clients.consumer import KafkaConsumer
from tests.integration.kafka.clients.producer import KafkaProducer
from tests.integration.kafka.data.factories import EventFactory
from tests.integration.kafka.data.topics import (
    TopicSpec,
    new_run_id,
    slugify_test_name,
    unique_group_name,
    unique_topic_name,
)
from tests.integration.kafka.steps.access import AccessSteps
from tests.integration.kafka.steps.consume import ConsumeSteps
from tests.integration.kafka.steps.offsets import OffsetSteps
from tests.integration.kafka.steps.publish import PublishSteps
from tests.integration.kafka.steps.topics import TopicSteps


class ResourceTracker:
    def __init__(
        self,
        admin: KafkaAdmin,
        settings: BrokerSettings,
        run_id: str,
        test_slug: str,
    ) -> None:
        self.admin = admin
        self.settings = settings
        self.run_id = run_id
        self.test_slug = test_slug
        self.topics: list[str] = []
        self.groups: list[str] = []
        self.consumers: list[ConsumeSteps] = []
        self.producers: list[PublishSteps] = []
        self._topic_index = 0
        self._group_indexes: dict[str, int] = {}
        self._topic_steps = TopicSteps(admin)

    def create_topic(self, *, partitions: int = 2) -> TopicSpec:
        name = unique_topic_name(self.run_id, self.test_slug, self._topic_index)
        self._topic_index += 1
        spec = self._topic_steps.create(partitions=partitions, name=name)
        self.topics.append(spec.name)
        return spec

    def track_group(self, group_id: str) -> str:
        if group_id not in self.groups:
            self.groups.append(group_id)
        return group_id

    def new_group(self, prefix: str = "test") -> str:
        index = self._group_indexes.get(prefix, 0)
        self._group_indexes[prefix] = index + 1
        name = unique_group_name(self.run_id, self.test_slug, prefix, index)
        return self.track_group(name)

    def track_consumer(self, steps: ConsumeSteps) -> ConsumeSteps:
        self.consumers.append(steps)
        return steps

    def track_producer(self, steps: PublishSteps) -> PublishSteps:
        self.producers.append(steps)
        return steps

    def cleanup(self) -> None:
        for producer in reversed(self.producers):
            producer.close()
        for consumer in reversed(self.consumers):
            consumer.close()
        if self.groups:
            time.sleep(0.2)
            self.admin.delete_groups(self.groups)
        self.admin.delete_topics(self.topics)


@pytest.fixture(scope="session")
def settings() -> BrokerSettings:
    return load_broker_settings()


@pytest.fixture(scope="session")
def run_id() -> str:
    return new_run_id()


@pytest.fixture(scope="session")
def admin(settings: BrokerSettings) -> KafkaAdmin:
    client = KafkaAdmin(settings)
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
def resources(
    admin: KafkaAdmin,
    settings: BrokerSettings,
    run_id: str,
    request: pytest.FixtureRequest,
):
    tracker = ResourceTracker(
        admin, settings, run_id, slugify_test_name(request.node.name)
    )
    yield tracker
    tracker.cleanup()


@pytest.fixture
def topic(resources: ResourceTracker) -> TopicSpec:
    return resources.create_topic()


@pytest.fixture
def events() -> EventFactory:
    return EventFactory()


@pytest.fixture
def open_producer(
    resources: ResourceTracker, settings: BrokerSettings
) -> Callable[..., PublishSteps]:
    def opener(role: str = "producer", **overrides: object) -> PublishSteps:
        credential = settings.credentials.for_role(role)
        producer = KafkaProducer(credential, settings, **overrides)
        return resources.track_producer(PublishSteps(producer))

    return opener


@pytest.fixture
def publish(open_producer: Callable[..., PublishSteps]) -> PublishSteps:
    return open_producer("producer")


@pytest.fixture
def open_consumer(
    resources: ResourceTracker, settings: BrokerSettings
) -> Callable[..., ConsumeSteps]:
    def opener(
        *,
        role: str = "consumer",
        group_id: str | None = None,
        auto_offset_reset: str = "earliest",
        **overrides: object,
    ) -> ConsumeSteps:
        group = resources.track_group(
            group_id or resources.new_group("test")
        )
        credential = settings.credentials.for_role(role)
        client = KafkaConsumer(
            credential,
            settings,
            group_id=group,
            auto_offset_reset=auto_offset_reset,
            **overrides,
        )
        return resources.track_consumer(ConsumeSteps(client))

    return opener


@pytest.fixture
def consume(open_consumer: Callable[..., ConsumeSteps]) -> ConsumeSteps:
    return open_consumer()


@pytest.fixture
def offsets(admin: KafkaAdmin) -> OffsetSteps:
    return OffsetSteps(admin)


@pytest.fixture
def access(settings: BrokerSettings) -> AccessSteps:
    return AccessSteps(settings)
