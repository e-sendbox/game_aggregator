from __future__ import annotations

import pytest

from tests.integration.kafka.clients.admin import KafkaAdminClient
from tests.integration.kafka.clients.config import KafkaConnection
from tests.integration.kafka.clients.consumer import KafkaConsumerClient
from tests.integration.kafka.clients.producer import KafkaProducerClient
from tests.integration.kafka.data.credentials import Credentials, KafkaEnv
from tests.integration.kafka.data.factories import EventFactory, user_headers
from tests.integration.kafka.data.topics import (
    TopicSpec,
    foreign_group_name,
    group_name,
)
from tests.integration.kafka.steps.access import AccessSteps
from tests.integration.kafka.steps.consume import ConsumeSteps
from tests.integration.kafka.steps.offsets import OffsetSteps
from tests.integration.kafka.steps.pipeline import PipelineSteps
from tests.integration.kafka.steps.publish import PublishSteps
from tests.integration.kafka.steps.topics import TopicSteps


@pytest.fixture(scope="session")
def admin(
    connection: KafkaConnection,
    kafka_env: KafkaEnv,
    broker: set[str],
) -> KafkaAdminClient:
    return KafkaAdminClient(connection.admin_config(kafka_env.admin))


@pytest.fixture
def events(run_id: str) -> EventFactory:
    return EventFactory(run_id)


@pytest.fixture
def headers() -> list[tuple[str, bytes]]:
    return user_headers()


@pytest.fixture
def topics(admin: KafkaAdminClient, run_id: str) -> TopicSteps:
    return TopicSteps(admin, run_id)


@pytest.fixture
def topic_factory(topics: TopicSteps):
    created: list[TopicSpec] = []

    def make(slug: str, partitions: int = 2) -> TopicSpec:
        spec = topics.create(slug, partitions=partitions)
        created.append(spec)
        return spec

    yield make
    for spec in reversed(created):
        try:
            topics.delete(spec)
        except Exception:
            pass


@pytest.fixture
def group_factory(
    topic_factory,
    admin: KafkaAdminClient,
    run_id: str,
):
    created: list[str] = []

    def make(slug: str) -> str:
        name = group_name(run_id, slug)
        created.append(name)
        return name

    yield make
    for name in reversed(created):
        admin.delete_group(name)


@pytest.fixture
def topic(topic_factory, request) -> TopicSpec:
    return topic_factory(request.node.name)


@pytest.fixture
def group(group_factory, request) -> str:
    return group_factory(request.node.name)


@pytest.fixture
def foreign_group(admin: KafkaAdminClient, run_id: str) -> str:
    name = foreign_group_name(run_id)
    yield name
    admin.delete_group(name)


@pytest.fixture
def producer_factory(
    connection: KafkaConnection,
    topic_factory,
):
    clients: list[KafkaProducerClient] = []

    def make(credentials: Credentials | None) -> KafkaProducerClient:
        client = KafkaProducerClient(connection.producer_config(credentials))
        clients.append(client)
        return client

    yield make
    for client in reversed(clients):
        client.close()


@pytest.fixture
def producer(
    producer_factory,
    producer_credentials: Credentials,
) -> KafkaProducerClient:
    return producer_factory(producer_credentials)


@pytest.fixture
def consumer_factory(
    connection: KafkaConnection,
    group_factory,
    topic_factory,
):
    clients: list[KafkaConsumerClient] = []

    def make(
        credentials: Credentials | None,
        group: str,
        auto_offset_reset: str = "earliest",
    ) -> KafkaConsumerClient:
        client = KafkaConsumerClient(
            connection.consumer_config(
                credentials,
                group,
                auto_offset_reset=auto_offset_reset,
            )
        )
        clients.append(client)
        return client

    yield make
    for client in reversed(clients):
        client.close()


@pytest.fixture
def consumer(
    consumer_factory,
    consumer_credentials: Credentials,
    group: str,
) -> KafkaConsumerClient:
    return consumer_factory(consumer_credentials, group)


@pytest.fixture
def publish(producer: KafkaProducerClient) -> PublishSteps:
    return PublishSteps(producer)


@pytest.fixture
def consume(consumer: KafkaConsumerClient) -> ConsumeSteps:
    return ConsumeSteps(consumer)


@pytest.fixture
def offsets(admin: KafkaAdminClient) -> OffsetSteps:
    return OffsetSteps(admin)


@pytest.fixture
def access(connection: KafkaConnection) -> AccessSteps:
    return AccessSteps(connection)


@pytest.fixture
def pipeline(
    publish: PublishSteps,
    consume: ConsumeSteps,
    offsets: OffsetSteps,
) -> PipelineSteps:
    return PipelineSteps(publish, consume, offsets)


@pytest.fixture
def telemetry_topic() -> str:
    return "telemetry.runs"
