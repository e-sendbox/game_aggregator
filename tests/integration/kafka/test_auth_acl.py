from __future__ import annotations

import pytest

from tests.integration.kafka.steps.consume import ConsumeSteps

pytestmark = [pytest.mark.integration, pytest.mark.kafka]


def _assert_ok(delivery) -> None:
    assert delivery.ok, f"{delivery.error_name}: {delivery.error_text}"


def _assert_failure(result, expected: str) -> None:
    assert not result.ok
    assert result.failure is not None
    assert result.error_name == expected, (
        f"expected {expected}, got {result.error_name}: "
        f"{result.failure.text if result.failure else 'no failure'}"
    )


# T-026,functional,A-12,S-09,D-19,G-17,A-12;S-09;D-19;G-17,P0,Продюсер с валидными кредами публикует в test.*,planned
@pytest.mark.p0
def test_t026_valid_producer_publishes(topic, events, publish):
    _assert_ok(publish.event(topic.name, events.minimal()))


# T-027,functional,A-12,S-10,D-20,G-17,A-12;S-10;D-20;G-17,P0,Консьюмер с валидными кредами читает test.* и коммитит в test-*,planned
@pytest.mark.p0
def test_t027_valid_consumer_reads_and_commits(
    topic,
    group,
    events,
    publish,
    offsets,
    consumer_factory,
    consumer_credentials,
):
    batch = events.batch(3)
    for event in batch:
        _assert_ok(publish.event(topic.name, event))

    consumer = ConsumeSteps(consumer_factory(consumer_credentials, group))
    consumer.subscribe(topic.name)
    messages = consumer.read_until(len(batch))
    consumer.commit()
    consumer.close()

    assert {message.event.event_id for message in messages} == {
        event.event_id for event in batch
    }
    committed = offsets.committed(group, topic.name, topic.partition_ids)
    for partition in {message.partition for message in messages}:
        assert committed[partition] > 0


# T-028,functional,A-13,S-11,D-10,G-18,A-13;S-11;D-10;G-18,P0,Неверный пароль отклоняется без зависания,planned
@pytest.mark.p0
def test_t028_wrong_password_is_rejected(access, invalid_password_credentials):
    result = access.attempt_authenticate(invalid_password_credentials, timeout=5.0)
    _assert_failure(result, "SASL_AUTHENTICATION_FAILED")
    assert result.elapsed < 15.0


# T-029,functional,A-14,S-12,D-11,G-19,A-14;S-12;D-11;G-19,P0,Неизвестный пользователь отклоняется без зависания,planned
@pytest.mark.p0
def test_t029_unknown_user_is_rejected(access, unknown_user_credentials):
    result = access.attempt_authenticate(unknown_user_credentials, timeout=5.0)
    _assert_failure(result, "SASL_AUTHENTICATION_FAILED")
    assert result.elapsed < 15.0


# T-030,functional,A-15,S-13,D-12,G-20,A-15;S-13;D-12;G-20,P0,Клиент без SASL отклоняется без зависания,planned
@pytest.mark.p0
def test_t030_client_without_sasl_is_rejected(access):
    result = access.attempt_authenticate(None, timeout=5.0)
    assert not result.ok
    assert result.failure is not None
    assert result.elapsed < 15.0


# T-031,functional,A-16,S-14,D-13,"G-21,G-24","A-16;S-14;D-13;G-21,G-24",P0,Продюсер без write ACL не пишет в telemetry.*,planned
@pytest.mark.p0
def test_t031_producer_without_write_acl_cannot_write_telemetry(
    telemetry_topic,
    events,
    access,
    producer_credentials,
    admin,
    offsets,
):
    partitions = admin.partition_ids(telemetry_topic)
    before = offsets.end_offsets(telemetry_topic, partitions)
    result = access.attempt_publish(
        producer_credentials,
        telemetry_topic,
        events.minimal(),
    )
    _assert_failure(result, "TOPIC_AUTHORIZATION_FAILED")
    after = offsets.end_offsets(telemetry_topic, partitions)
    assert before == after


# T-032,functional,A-16,S-15,D-13,"G-22,G-24","A-16;S-15;D-13;G-22,G-24",P0,Консьюмер без read ACL не читает telemetry.*,planned
@pytest.mark.p0
def test_t032_consumer_without_read_acl_cannot_read_telemetry(
    telemetry_topic,
    group,
    access,
    consumer_credentials,
    admin,
):
    partitions = admin.partition_ids(telemetry_topic)
    result = access.attempt_read(
        consumer_credentials,
        telemetry_topic,
        partitions,
        group,
    )
    _assert_failure(result, "TOPIC_AUTHORIZATION_FAILED")
    assert result.messages == []


# T-033,functional,A-16,S-16,D-14,G-23,A-16;S-16;D-14;G-23,P0,Консьюмер без group ACL не коммитит в чужую группу,planned
@pytest.mark.p0
def test_t033_consumer_without_group_acl_cannot_commit(
    topic,
    foreign_group,
    events,
    publish,
    access,
    consumer_credentials,
    offsets,
):
    _assert_ok(publish.event(topic.name, events.minimal()))
    before = offsets.committed(foreign_group, topic.name, topic.partition_ids)
    result = access.attempt_subscribe_commit(
        consumer_credentials,
        topic.name,
        foreign_group,
    )
    _assert_failure(result, "GROUP_AUTHORIZATION_FAILED")
    after = offsets.committed(foreign_group, topic.name, topic.partition_ids)
    assert before == after


# T-034,functional,A-16,S-23,D-02,G-22,A-16;S-23;D-02;G-22,P0,Продюсер без read ACL не читает test.*,planned
@pytest.mark.p0
def test_t034_producer_without_read_acl_cannot_read_test_topic(
    topic,
    events,
    publish,
    access,
    producer_credentials,
):
    _assert_ok(publish.event(topic.name, events.minimal()))
    result = access.attempt_read_without_group(
        producer_credentials,
        topic.name,
        topic.partition_ids,
    )
    _assert_failure(result, "TOPIC_AUTHORIZATION_FAILED")
    assert result.messages == []


# T-035,functional,A-16,S-24,D-01,G-21,A-16;S-24;D-01;G-21,P0,Консьюмер без write ACL не пишет в test.*,planned
@pytest.mark.p0
def test_t035_consumer_without_write_acl_cannot_write_test_topic(
    topic,
    events,
    access,
    consumer_credentials,
    offsets,
):
    before = offsets.end_offsets(topic.name, topic.partition_ids)
    result = access.attempt_publish(
        consumer_credentials,
        topic.name,
        events.minimal(),
    )
    _assert_failure(result, "TOPIC_AUTHORIZATION_FAILED")
    after = offsets.end_offsets(topic.name, topic.partition_ids)
    assert before == after


# T-036,functional,A-17,S-17,D-01,G-25,A-17;S-17;D-01;G-25,P0,После отказа по ACL валидная сессия продолжает работать,planned
@pytest.mark.p0
def test_t036_valid_session_continues_after_acl_denial(
    topic,
    telemetry_topic,
    events,
    publish,
):
    denied = publish.event(telemetry_topic, events.minimal())
    _assert_failure(denied, "TOPIC_AUTHORIZATION_FAILED")

    allowed = publish.event(topic.name, events.minimal())
    _assert_ok(allowed)
