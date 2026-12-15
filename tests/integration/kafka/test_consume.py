from __future__ import annotations

import time

import pytest
from qase.pytest import qase

from tests.integration.kafka.data.envelope import EVENT_TYPES

pytestmark = [pytest.mark.integration, pytest.mark.kafka]


def _messages_for_partition(messages, partition):
    return sorted(
        (message for message in messages if message.partition == partition),
        key=lambda message: message.offset,
    )


def _expected_ids(events, partitions, partition):
    return [
        event.event_id
        for event, event_partition in zip(events, partitions)
        if event_partition == partition
    ]


@qase.id(46)
@pytest.mark.p0
def test_t010_read_from_beginning_returns_all_events_in_offset_order(
    topic, events, publish, consume
):
    batch = events.batch(8)
    partitions = [0, 0, 0, 0, 1, 1, 1, 1]
    deliveries = publish.batch(topic.name, batch, partitions=partitions)
    assert all(delivery.ok for delivery in deliveries), deliveries

    messages = consume.from_beginning(topic.name, expected=len(batch))
    assert len(messages) == len(batch)
    assert {message.partition for message in messages} == {0, 1}
    by_id = {event.event_id: event for event in batch}
    for partition in (0, 1):
        partition_messages = _messages_for_partition(messages, partition)
        expected_ids = _expected_ids(batch, partitions, partition)
        assert [m.offset for m in partition_messages] == list(range(len(expected_ids)))
        assert [m.event().event_id for m in partition_messages] == expected_ids
        assert all(m.event() == by_id[m.event().event_id] for m in partition_messages)


@qase.id(47)
@pytest.mark.p0
def test_t011_reset_earliest_repeats_events_from_offset_zero(topic, events, publish, open_consumer, offsets):
    batch = events.batch(6)
    partitions = [0, 1, 0, 1, 0, 1]
    deliveries = publish.batch(topic.name, batch, partitions=partitions)
    assert all(delivery.ok for delivery in deliveries), deliveries

    first = open_consumer()
    group_id = first.group_id
    messages = first.from_beginning(topic.name, expected=len(batch))
    first.commit(messages)
    first.close()

    offsets.reset(topic.name, group_id, "earliest")
    second = open_consumer(group_id=group_id)
    repeated = second.from_beginning(topic.name, expected=len(batch))
    assert len(repeated) == len(batch)
    for partition in (0, 1):
        partition_messages = _messages_for_partition(repeated, partition)
        expected_ids = _expected_ids(batch, partitions, partition)
        assert [m.offset for m in partition_messages] == list(range(len(expected_ids)))
        assert [m.event().event_id for m in partition_messages] == expected_ids


@qase.id(48)
@pytest.mark.p1
def test_t012_read_from_beginning_empty_topic_times_out(topic, open_consumer):
    reader = open_consumer()
    started = time.monotonic()
    messages = reader.from_beginning(topic.name, timeout=1.5)
    elapsed = time.monotonic() - started
    assert messages == []
    assert elapsed < 5.0


@qase.id(49)
@pytest.mark.p0
def test_t013_read_from_end_returns_only_new_events(topic, events, publish, open_consumer):
    old = events.batch(4)
    deliveries = publish.batch(topic.name, old, partitions=[0, 1, 0, 1])
    assert all(delivery.ok for delivery in deliveries), deliveries

    first = open_consumer()
    group_id = first.group_id
    old_messages = first.from_beginning(topic.name, expected=len(old))
    first.commit(old_messages)
    first.close()

    new = events.batch(4)
    deliveries = publish.batch(topic.name, new, partitions=[0, 1, 0, 1])
    assert all(delivery.ok for delivery in deliveries), deliveries

    second = open_consumer(group_id=group_id, auto_offset_reset="latest")
    messages = second.from_end(topic.name, expected=len(new))
    assert {message.event().event_id for message in messages} == {
        event.event_id for event in new
    }
    assert {message.event().event_id for message in messages}.isdisjoint(
        {event.event_id for event in old}
    )


@qase.id(50)
@pytest.mark.p1
def test_t014_read_from_end_empty_topic_times_out(topic, open_consumer):
    reader = open_consumer(auto_offset_reset="latest")
    started = time.monotonic()
    messages = reader.from_end(topic.name, timeout=1.5)
    elapsed = time.monotonic() - started
    assert messages == []
    assert elapsed < 5.0


@qase.id(51)
@pytest.mark.p0
def test_t015_read_from_specific_offset_starts_exactly_there(
    topic, events, publish, consume
):
    batch = events.batch(10)
    deliveries = publish.batch(
        topic.name, batch, partitions=[0] * len(batch)
    )
    deliveries.append(publish.event(topic.name, events.full(), partition=1))
    assert all(delivery.ok for delivery in deliveries), deliveries

    messages = consume.from_offset(topic.name, 0, 3, expected=7)
    assert [message.offset for message in messages] == list(range(3, 10))
    assert [message.event().event_id for message in messages] == [
        event.event_id for event in batch[3:]
    ]
    assert [message.event() for message in messages] == batch[3:]


@qase.id(52)
@pytest.mark.p0
def test_t016_read_limit_n_is_respected(topic, events, publish, consume):
    batch = events.batch(10)
    partitions = [0, 1, 0, 1, 0, 1, 0, 1, 0, 1]
    deliveries = publish.batch(topic.name, batch, partitions=partitions)
    assert all(delivery.ok for delivery in deliveries), deliveries

    messages = consume.limited(topic.name, 3)
    assert len(messages) == 3
    assert len(messages) <= 3
    by_id = {event.event_id: event for event in batch}
    for message in messages:
        event = message.event()
        assert event == by_id[event.event_id]


@qase.id(53)
@pytest.mark.p0
def test_t017_read_all_partitions_sees_keyed_and_keyless_events(
    topic, events, publish, consume
):
    keyed = events.batch(4)
    keyless = events.batch(20)
    batch = keyed + keyless
    keys = [b"same-key"] * len(keyed) + [None] * len(keyless)
    deliveries = publish.batch(topic.name, batch, keys=keys)
    assert all(delivery.ok for delivery in deliveries), deliveries

    messages = consume.all_partitions(topic.name, expected=len(batch), timeout=10.0)
    assert len(messages) == len(batch)
    assert {message.event().event_id for message in messages} == {
        event.event_id for event in batch
    }
    keyed_messages = [message for message in messages if message.key is not None]
    keyless_messages = [message for message in messages if message.key is None]
    assert all(message.key == b"same-key" for message in keyed_messages)
    assert len({message.partition for message in keyed_messages}) == 1
    assert {message.partition for message in keyless_messages} == {0, 1}
    for partition in (0, 1):
        offsets = [m.offset for m in _messages_for_partition(messages, partition)]
        assert offsets == sorted(offsets)


@qase.id(54)
@pytest.mark.p1
def test_t018_read_all_partitions_preserves_types_and_order(
    topic, events, publish, consume
):
    batch = [events.typed(event_type) for event_type in EVENT_TYPES]
    partitions = [0, 1, 0, 1, 0, 1]
    deliveries = publish.batch(topic.name, batch, partitions=partitions)
    assert all(delivery.ok for delivery in deliveries), deliveries

    messages = consume.all_partitions(topic.name, expected=len(batch))
    assert len(messages) == len(batch)
    assert {message.event().event_type for message in messages} == set(EVENT_TYPES)
    by_id = {event.event_id: event for event in batch}
    for partition in (0, 1):
        partition_messages = _messages_for_partition(messages, partition)
        expected_ids = _expected_ids(batch, partitions, partition)
        assert [m.offset for m in partition_messages] == list(range(len(expected_ids)))
        assert [m.event().event_id for m in partition_messages] == expected_ids
        assert all(m.event() == by_id[m.event().event_id] for m in partition_messages)
