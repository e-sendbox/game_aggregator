from __future__ import annotations

import pytest
from qase.pytest import qase

from tests.integration.kafka.data.topics import TELEMETRY_TOPIC

pytestmark = [pytest.mark.integration, pytest.mark.kafka]


@qase.id(62)
@pytest.mark.p0
def test_t026_valid_producer_publishes_to_test_topic(topic, events, publish, consume):
    event = events.minimal()
    delivery = publish.event(topic.name, event, key=b"valid-producer-key")
    assert delivery.ok, delivery

    messages = consume.from_beginning(topic.name, expected=1)
    assert len(messages) == 1
    assert messages[0].event() == event
    assert messages[0].key == b"valid-producer-key"


@qase.id(63)
@pytest.mark.p0
def test_t027_valid_consumer_reads_and_commits_to_test_group(
    topic, events, publish, consume, offsets
):
    event = events.full()
    assert publish.event(topic.name, event).ok

    messages = consume.from_beginning(topic.name, expected=1)
    assert len(messages) == 1
    assert messages[0].event() == event
    assert consume.group_id.startswith("test-")
    consume.commit(messages)

    committed = offsets.committed_offsets(consume.group_id, topic.name)
    end = offsets.end_offsets(topic.name)
    for partition in {message.partition for message in messages}:
        assert committed[partition] == end[partition]


@qase.id(64)
@pytest.mark.p0
def test_t028_wrong_password_rejected_without_hang(access):
    attempt = access.authenticate(
        role="producer", password="definitely-wrong-password"
    )
    assert not attempt.ok
    assert any(name == "SASL_AUTHENTICATION_FAILED" for name, _ in attempt.errors)
    assert attempt.elapsed < 10.0


@qase.id(65)
@pytest.mark.p0
def test_t029_unknown_user_rejected_without_hang(access):
    attempt = access.authenticate(
        role="producer",
        username="unknown-integration-user",
        password="irrelevant-password",
    )
    assert not attempt.ok
    assert any(name == "SASL_AUTHENTICATION_FAILED" for name, _ in attempt.errors)
    assert attempt.elapsed < 10.0


@qase.id(66)
@pytest.mark.p0
def test_t030_client_without_sasl_rejected_without_hang(access):
    attempt = access.authenticate(role="producer", with_sasl=False)
    assert not attempt.ok
    assert attempt.errors
    assert attempt.elapsed < 10.0


@qase.id(67)
@pytest.mark.p0
def test_t031_producer_without_write_acl_cannot_write_telemetry(
    events, access, offsets
):
    before = offsets.end_offsets(TELEMETRY_TOPIC)
    delivery = access.publish(
        role="producer",
        topic=TELEMETRY_TOPIC,
        event=events.minimal(),
        key=b"forbidden-telemetry-write",
    )
    assert not delivery.ok
    assert delivery.error_name == "TOPIC_AUTHORIZATION_FAILED"
    assert offsets.end_offsets(TELEMETRY_TOPIC) == before


@qase.id(68)
@pytest.mark.p0
def test_t032_consumer_without_read_acl_cannot_read_telemetry(access, resources):
    group_id = resources.new_group("test")
    attempt = access.attempt_read(
        role="consumer",
        topic=TELEMETRY_TOPIC,
        group_id=group_id,
        partition=0,
        timeout=2.0,
    )
    assert attempt.error_name == "TOPIC_AUTHORIZATION_FAILED"
    assert attempt.messages == []
    assert attempt.elapsed < 10.0


@qase.id(69)
@pytest.mark.p0
def test_t033_consumer_without_group_acl_cannot_join_foreign_group(
    topic, events, publish, access, offsets, resources
):
    assert publish.event(topic.name, events.full()).ok
    foreign_group = resources.new_group("foreign-integration")
    before = offsets.committed_offsets(foreign_group, topic.name)
    attempt = access.attempt_read(
        role="consumer",
        topic=topic.name,
        group_id=foreign_group,
        partition=0,
        timeout=2.0,
    )
    assert attempt.error_name == "GROUP_AUTHORIZATION_FAILED"
    assert attempt.messages == []
    after = offsets.committed_offsets(foreign_group, topic.name)
    assert after == before
    assert after == {}


@qase.id(70)
@pytest.mark.p0
def test_t034_producer_without_read_acl_cannot_read_test_topic(
    topic, events, publish, access
):
    event = events.full()
    assert publish.event(topic.name, event, key=b"producer-write").ok

    attempt = access.direct_fetch(
        role="producer",
        topic=topic.name,
        partition=0,
        timeout_ms=2500,
    )
    assert attempt.error_name == "TOPIC_AUTHORIZATION_FAILED"
    assert attempt.messages_count == 0
    assert attempt.elapsed < 10.0


@qase.id(71)
@pytest.mark.p0
def test_t035_consumer_without_write_acl_cannot_write_test_topic(
    topic, events, access, offsets
):
    before = offsets.end_offsets(topic.name)
    delivery = access.publish(
        role="consumer",
        topic=topic.name,
        event=events.minimal(),
        key=b"forbidden-consumer-write",
    )
    assert not delivery.ok
    assert delivery.error_name == "TOPIC_AUTHORIZATION_FAILED"
    assert offsets.end_offsets(topic.name) == before


@qase.id(72)
@pytest.mark.p0
def test_t036_valid_session_continues_after_acl_failure(
    topic, events, publish, consume
):
    first = events.minimal()
    forbidden = events.full()
    last = events.minimal()

    assert publish.event(topic.name, first, key=b"first-allowed").ok
    denied = publish.event(
        TELEMETRY_TOPIC, forbidden, key=b"forbidden-operation"
    )
    assert not denied.ok
    assert denied.error_name == "TOPIC_AUTHORIZATION_FAILED"
    assert publish.event(topic.name, last, key=b"last-allowed").ok

    messages = consume.from_beginning(topic.name, expected=2)
    assert {message.event().event_id for message in messages} == {
        first.event_id,
        last.event_id,
    }
