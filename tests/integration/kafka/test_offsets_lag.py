from __future__ import annotations

import pytest
from qase.pytest import qase

pytestmark = [pytest.mark.integration, pytest.mark.kafka]


@qase.id(55)
@pytest.mark.p0
def test_t019_commit_offset_and_lag_are_consistent(topic, events, publish, consume, offsets):
    batch = events.batch(6)
    partitions = [0, 0, 0, 1, 1, 1]
    deliveries = publish.batch(topic.name, batch, partitions=partitions)
    assert all(delivery.ok for delivery in deliveries), deliveries

    messages = consume.from_beginning(topic.name, expected=len(batch))
    committed = consume.commit(messages)
    end = offsets.end_offsets(topic.name)
    stored = offsets.committed_offsets(consume.group_id, topic.name)

    for partition in (0, 1):
        last_offset = max(
            message.offset for message in messages if message.partition == partition
        )
        assert committed[partition] == last_offset + 1
        assert stored[partition] == last_offset + 1
    assert offsets.lag(topic.name, consume.group_id) == {0: 0, 1: 0}
    assert stored == end


@qase.id(56)
@pytest.mark.p0
def test_t020_consumer_catches_up_without_loss_after_idle(
    topic, events, publish, open_consumer, offsets
):
    initial = events.minimal()
    assert publish.event(topic.name, initial, partition=0).ok

    first = open_consumer()
    group_id = first.group_id
    initial_messages = first.from_beginning(topic.name, expected=1)
    first.commit(initial_messages)
    first.close()

    batch = events.batch(10)
    partitions = [0, 1, 0, 1, 0, 1, 0, 1, 0, 1]
    deliveries = publish.batch(topic.name, batch, partitions=partitions)
    assert all(delivery.ok for delivery in deliveries), deliveries
    assert sum(offsets.lag(topic.name, group_id).values()) > 0

    second = open_consumer(group_id=group_id)
    messages = second.from_beginning(topic.name, expected=len(batch))
    assert len(messages) == len(batch)
    assert {message.event().event_id for message in messages} == {
        event.event_id for event in batch
    }
    second.commit(messages)
    assert offsets.lag(topic.name, group_id) == {0: 0, 1: 0}


@qase.id(57)
@pytest.mark.p1
def test_t021_lag_is_zero_after_processing_all_events(
    topic, events, publish, consume, offsets
):
    batch = events.batch(6)
    deliveries = publish.batch(topic.name, batch, partitions=[0, 0, 0, 1, 1, 1])
    assert all(delivery.ok for delivery in deliveries), deliveries

    first = consume.limited(topic.name, 2)
    consume.commit(first)
    end = offsets.end_offsets(topic.name)
    stored = offsets.committed_offsets(consume.group_id, topic.name)
    lag = offsets.lag(topic.name, consume.group_id)
    for partition in (0, 1):
        assert lag[partition] == end[partition] - stored.get(partition, 0)
    assert sum(lag.values()) > 0

    rest = consume.from_beginning(topic.name, expected=4)
    assert len(rest) == 4
    consume.commit(rest)
    assert offsets.lag(topic.name, consume.group_id) == {0: 0, 1: 0}


@qase.id(58)
@pytest.mark.p0
def test_t022_lag_grows_while_consumer_is_stopped(
    topic, events, publish, open_consumer, offsets
):
    initial = events.batch(2)
    deliveries = publish.batch(topic.name, initial, partitions=[0, 1])
    assert all(delivery.ok for delivery in deliveries), deliveries

    first = open_consumer()
    group_id = first.group_id
    messages = first.from_beginning(topic.name, expected=len(initial))
    first.commit(messages)
    first.close()
    assert sum(offsets.lag(topic.name, group_id).values()) == 0

    first_batch = events.batch(5)
    deliveries = publish.batch(topic.name, first_batch, partitions=[0, 1, 0, 1, 0])
    assert all(delivery.ok for delivery in deliveries), deliveries
    lag_after_first = sum(offsets.lag(topic.name, group_id).values())
    assert lag_after_first > 0

    second_batch = events.batch(5)
    deliveries = publish.batch(topic.name, second_batch, partitions=[1, 0, 1, 0, 1])
    assert all(delivery.ok for delivery in deliveries), deliveries
    lag_after_second = sum(offsets.lag(topic.name, group_id).values())
    assert lag_after_second > lag_after_first

    second = open_consumer(group_id=group_id)
    queued = first_batch + second_batch
    caught_up = second.from_beginning(topic.name, expected=len(queued))
    assert len(caught_up) == len(queued)
    assert {message.event().event_id for message in caught_up} == {
        event.event_id for event in queued
    }
    second.commit(caught_up)
    assert offsets.lag(topic.name, group_id) == {0: 0, 1: 0}


@qase.id(59)
@pytest.mark.p0
def test_t023_reset_earliest_returns_reading_to_offset_zero(
    topic, events, publish, open_consumer, offsets
):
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
    assert {message.event().event_id for message in repeated} == {
        event.event_id for event in batch
    }
    for partition in (0, 1):
        offsets_on_partition = sorted(
            message.offset
            for message in repeated
            if message.partition == partition
        )
        assert offsets_on_partition and offsets_on_partition[0] == 0
    assert offsets.committed_offsets(group_id, topic.name) == {0: 0, 1: 0}


@qase.id(60)
@pytest.mark.p0
def test_t024_reset_latest_moves_reading_past_end(
    topic, events, publish, open_consumer, offsets
):
    old = events.batch(4)
    deliveries = publish.batch(topic.name, old, partitions=[0, 1, 0, 1])
    assert all(delivery.ok for delivery in deliveries), deliveries

    first = open_consumer()
    group_id = first.group_id
    old_messages = first.from_beginning(topic.name, expected=len(old))
    first.commit(old_messages)
    first.close()

    old_end = offsets.end_offsets(topic.name)
    offsets.reset(topic.name, group_id, "latest")
    new = events.batch(2)
    deliveries = publish.batch(topic.name, new, partitions=[0, 1])
    assert all(delivery.ok for delivery in deliveries), deliveries

    second = open_consumer(group_id=group_id, auto_offset_reset="latest")
    messages = second.from_end(topic.name, expected=len(new))
    assert {message.event().event_id for message in messages} == {
        event.event_id for event in new
    }
    for message in messages:
        assert message.offset >= old_end[message.partition]
    assert {message.event().event_id for message in messages}.isdisjoint(
        {event.event_id for event in old}
    )


@qase.id(61)
@pytest.mark.p1
def test_t025_state_after_reset_latest_does_not_return_old_events(
    topic, events, publish, open_consumer, offsets
):
    old = events.batch(4)
    deliveries = publish.batch(topic.name, old, partitions=[0, 1, 0, 1])
    assert all(delivery.ok for delivery in deliveries), deliveries

    first = open_consumer()
    group_id = first.group_id
    old_messages = first.from_beginning(topic.name, expected=len(old))
    first.commit(old_messages)
    first.close()

    offsets.reset(topic.name, group_id, "latest")
    second = open_consumer(group_id=group_id, auto_offset_reset="latest")
    assert second.from_end(topic.name, timeout=1.5) == []

    new = events.batch(2)
    deliveries = publish.batch(topic.name, new, partitions=[0, 1])
    assert all(delivery.ok for delivery in deliveries), deliveries
    messages = second.from_end(topic.name, expected=len(new))
    assert {message.event().event_id for message in messages} == {
        event.event_id for event in new
    }
    assert {message.event().event_id for message in messages}.isdisjoint(
        {event.event_id for event in old}
    )
