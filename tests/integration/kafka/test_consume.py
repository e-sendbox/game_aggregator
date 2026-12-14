from __future__ import annotations

import pytest

from tests.integration.kafka.data.factories import EVENT_TYPES
from tests.integration.kafka.steps.consume import ConsumeSteps

pytestmark = [pytest.mark.integration, pytest.mark.kafka]


def _assert_deliveries_ok(deliveries) -> None:
    for delivery in deliveries:
        assert delivery.ok, (
            f"delivery failed: {delivery.error_name}: {delivery.error_text}"
        )


# T-010,functional,A-03,S-02,D-02,"G-02,G-04","A-03;S-02;D-02;G-02,G-04",P0,Чтение с начала отдаёт весь топик в порядке офсетов,planned
@pytest.mark.p0
def test_t010_read_from_beginning(topic, events, publish, consume):
    batch = events.batch(6)
    _assert_deliveries_ok(publish.batch(topic.name, batch))

    consume.assign_beginning(topic.name, topic.partition_ids)
    messages = consume.read_until(len(batch))
    assert len(messages) == len(batch)
    assert {message.event.event_id for message in messages} == {
        event.event_id for event in batch
    }
    for message in messages:
        original = next(
            event for event in batch if event.event_id == message.event.event_id
        )
        assert message.event.to_dict() == original.to_dict()
    for partition in {message.partition for message in messages}:
        offsets = [
            message.offset for message in messages if message.partition == partition
        ]
        assert offsets == sorted(offsets)
        assert min(offsets) == 0


# T-011,functional,A-03,S-07,D-04,"G-04,G-13","A-03;S-07;D-04;G-04,G-13",P0,После сброса на earliest чтение с начала повторяет события,planned
@pytest.mark.p0
def test_t011_read_from_beginning_after_earliest_reset(
    topic,
    events,
    publish,
    offsets,
    consumer_factory,
    consumer_credentials,
    group,
):
    batch = events.batch(5)
    _assert_deliveries_ok(publish.batch(topic.name, batch, key="same-key"))

    first = ConsumeSteps(consumer_factory(consumer_credentials, group))
    first.subscribe(topic.name)
    assert len(first.read_until(len(batch))) == len(batch)
    first.commit()
    first.close()

    reset = offsets.reset(group, topic.name, topic.partition_ids, "earliest")
    assert reset == {partition: 0 for partition in topic.partition_ids}

    second = ConsumeSteps(consumer_factory(consumer_credentials, group))
    second.subscribe(topic.name)
    messages = second.read_until(len(batch))
    assert len(messages) == len(batch)
    assert {message.event.event_id for message in messages} == {
        event.event_id for event in batch
    }
    for partition in {message.partition for message in messages}:
        partition_offsets = [
            message.offset for message in messages if message.partition == partition
        ]
        assert min(partition_offsets) == 0


# T-012,functional,A-03,S-21,D-16,G-26,A-03;S-21;D-16;G-26,P1,Чтение пустого топика завершается без зависания,planned
@pytest.mark.p1
def test_t012_read_empty_topic_from_beginning(topic, consume):
    messages, elapsed = consume.read_empty(
        topic.name,
        topic.partition_ids,
        timeout=2.0,
    )
    assert messages == []
    assert elapsed < 5.0


# T-013,functional,A-04,S-04,D-02,G-05,A-04;S-04;D-02;G-05,P0,Чтение с конца не отдаёт старые события,planned
@pytest.mark.p0
def test_t013_read_from_end_returns_only_new(topic, events, publish, consume, offsets):
    old = events.batch(5)
    _assert_deliveries_ok(publish.batch(topic.name, old))
    end_offsets = offsets.end_offsets(topic.name, topic.partition_ids)

    consume.assign_end(topic.name, end_offsets)
    new = events.batch(3)
    _assert_deliveries_ok(publish.batch(topic.name, new))

    messages = consume.read_until(len(new))
    assert len(messages) == len(new)
    assert {message.event.event_id for message in messages} == {
        event.event_id for event in new
    }
    for message in messages:
        assert message.offset >= end_offsets[message.partition]


# T-014,functional,A-04,S-21,D-16,G-26,A-04;S-21;D-16;G-26,P1,Чтение с конца пустого топика завершается без зависания,planned
@pytest.mark.p1
def test_t014_read_empty_topic_from_end(topic, consume, offsets):
    end_offsets = offsets.end_offsets(topic.name, topic.partition_ids)
    messages, elapsed = consume.read_empty_at(
        topic.name,
        end_offsets,
        timeout=2.0,
    )
    assert messages == []
    assert elapsed < 5.0


# T-015,functional,A-05,S-02,D-08,"G-02,G-06","A-05;S-02;D-08;G-02,G-06",P0,Чтение с конкретного офсета начинается ровно с него,planned
@pytest.mark.p0
def test_t015_read_from_specific_offset(topic, events, publish, consume):
    batch = events.batch(10)
    _assert_deliveries_ok(publish.batch(topic.name, batch, partition=0))

    messages = consume.read_from_offset(topic.name, 0, 3, limit=10)
    assert len(messages) == 7
    assert messages[0].offset == 3
    assert [message.offset for message in messages] == [3, 4, 5, 6, 7, 8, 9]
    assert [message.event.event_id for message in messages] == [
        event.event_id for event in batch[3:]
    ]


# T-016,functional,A-06,S-02,D-08,"G-02,G-07","A-06;S-02;D-08;G-02,G-07",P0,Лимит N соблюдается при чтении,planned
@pytest.mark.p0
def test_t016_read_with_limit(topic, events, publish, consume):
    batch = events.batch(10)
    _assert_deliveries_ok(publish.batch(topic.name, batch, partition=0))

    consume.assign_beginning(topic.name, [0])
    messages = consume.read_limit(3)
    assert len(messages) == 3
    assert [message.offset for message in messages] == [0, 1, 2]
    assert [message.event.event_id for message in messages] == [
        event.event_id for event in batch[:3]
    ]


# T-017,functional,A-07,S-20,D-21,"G-03,G-08","A-07;S-20;D-21;G-03,G-08",P0,Чтение всех партиций видит ключевые и бесключевые события,planned
@pytest.mark.p0
def test_t017_read_all_partitions_with_keys(topic, events, publish, consume):
    keyed = events.batch(5)
    keyless = events.batch(20)
    keyed_deliveries = publish.batch(topic.name, keyed, key="same-key")
    keyless_deliveries = publish.batch(topic.name, keyless)
    _assert_deliveries_ok(keyed_deliveries + keyless_deliveries)
    assert len({delivery.partition for delivery in keyed_deliveries}) == 1
    assert {delivery.partition for delivery in keyless_deliveries} == {0, 1}

    consume.assign_beginning(topic.name, topic.partition_ids)
    messages = consume.read_until(len(keyed) + len(keyless))
    assert len(messages) == len(keyed) + len(keyless)
    assert {message.partition for message in messages} == {0, 1}


# T-018,functional,A-07,S-02,D-03,"G-08,G-27","A-07;S-02;D-03;G-08,G-27",P1,Чтение всех партиций сохраняет типы событий и порядок,planned
@pytest.mark.p1
def test_t018_read_all_partitions_with_types_and_order(topic, events, publish, consume):
    batch = [events.typed(event_type) for event_type in EVENT_TYPES]
    for index, event in enumerate(batch):
        delivery = publish.event(topic.name, event, partition=index % 2)
        assert delivery.ok, f"{delivery.error_name}: {delivery.error_text}"

    consume.assign_beginning(topic.name, topic.partition_ids)
    messages = consume.read_until(len(batch))
    assert len(messages) == len(batch)
    assert {message.event.event_type for message in messages} == set(EVENT_TYPES)
    for partition in {message.partition for message in messages}:
        partition_messages = [
            message for message in messages if message.partition == partition
        ]
        offsets = [message.offset for message in partition_messages]
        assert offsets == sorted(offsets)
        assert len(partition_messages) == 3
