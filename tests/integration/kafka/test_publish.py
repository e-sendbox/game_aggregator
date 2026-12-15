from __future__ import annotations

import pytest
from qase.pytest import qase

from tests.integration.kafka.data.envelope import EVENT_TYPES
from tests.integration.kafka.data.factories import user_headers

pytestmark = [pytest.mark.integration, pytest.mark.kafka]


@qase.id(37)
@pytest.mark.p0
def test_t001_publish_minimal_envelope(topic, events, publish, consume):
    event = events.minimal()
    delivery = publish.event(topic.name, event)
    assert delivery.ok, delivery

    messages = consume.from_beginning(topic.name, expected=1)
    assert len(messages) == 1
    message = messages[0]
    assert message.event() == event
    assert message.topic == topic.name
    assert message.key is None
    assert message.headers == []
    assert message.timestamp[0] > 0
    assert "research_id" not in message.event().to_dict()


@qase.id(38)
@pytest.mark.p0
def test_t002_publish_full_envelope(topic, events, publish, consume):
    event = events.full()
    delivery = publish.event(topic.name, event)
    assert delivery.ok, delivery

    messages = consume.from_beginning(topic.name, expected=1)
    assert len(messages) == 1
    message = messages[0]
    assert message.event() == event
    assert message.event().research_id == event.research_id
    assert message.topic == topic.name
    assert message.timestamp[0] > 0


@qase.id(39)
@pytest.mark.p0
def test_t003_publish_all_event_types(topic, events, publish, consume):
    batch = [events.typed(event_type) for event_type in EVENT_TYPES]
    deliveries = publish.batch(topic.name, batch)
    assert all(delivery.ok for delivery in deliveries), deliveries

    messages = consume.from_beginning(topic.name, expected=len(batch))
    assert len(messages) == len(batch)
    assert {message.event().event_type for message in messages} == set(EVENT_TYPES)
    by_id = {event.event_id: event for event in batch}
    for message in messages:
        event = message.event()
        assert event == by_id[event.event_id]


@qase.id(40)
@pytest.mark.p1
def test_t004_publish_special_chars_and_nested_json(topic, events, publish, consume):
    event = events.special_chars()
    delivery = publish.event(topic.name, event)
    assert delivery.ok, delivery

    messages = consume.from_beginning(topic.name, expected=1)
    assert len(messages) == 1
    message = messages[0]
    assert message.event() == event
    assert "😀" in message.value.decode("utf-8")
    assert message.event().data["nested"]["json"] == '{"ok": true, "quotes": "\\"value\\""}'


@qase.id(41)
@pytest.mark.p1
def test_t005_publish_headers_round_trip(topic, events, publish, consume):
    headers = user_headers()
    event = events.full()
    delivery = publish.event(topic.name, event, headers=headers)
    assert delivery.ok, delivery

    messages = consume.from_beginning(topic.name, expected=1)
    assert len(messages) == 1
    message = messages[0]
    assert message.event() == event
    assert message.headers == headers


@qase.id(42)
@pytest.mark.p0
def test_t006_keyed_events_go_to_one_partition(topic, events, publish, consume):
    batch = events.batch(8)
    key = b"same-key"
    deliveries = publish.batch(topic.name, batch, keys=[key] * len(batch))
    assert all(delivery.ok for delivery in deliveries), deliveries
    assert len({delivery.partition for delivery in deliveries}) == 1

    messages = consume.from_beginning(topic.name, expected=len(batch))
    assert len(messages) == len(batch)
    assert all(message.key == key for message in messages)
    assert len({message.partition for message in messages}) == 1
    assert {message.event().event_id for message in messages} == {
        event.event_id for event in batch
    }


@qase.id(43)
@pytest.mark.p0
def test_t007_keyless_events_spread_across_both_partitions(topic, events, publish, consume):
    batch = events.batch(20)
    deliveries = publish.batch(topic.name, batch)
    assert all(delivery.ok for delivery in deliveries), deliveries

    messages = consume.from_beginning(topic.name, expected=len(batch), timeout=10.0)
    assert len(messages) == len(batch)
    assert all(message.key is None for message in messages)
    assert {message.partition for message in messages} == {0, 1}
    assert {message.event().event_id for message in messages} == {
        event.event_id for event in batch
    }


@qase.id(44)
@pytest.mark.p1
def test_t008_repeat_publish_creates_second_record(topic, events, publish, consume):
    event = events.full()
    deliveries = publish.duplicate(topic.name, event, key=b"duplicate-key")
    assert all(delivery.ok for delivery in deliveries), deliveries

    messages = consume.from_beginning(topic.name, expected=2)
    assert len(messages) == 2
    assert len({(message.partition, message.offset) for message in messages}) == 2
    assert all(message.event() == event for message in messages)


@qase.id(45)
@pytest.mark.p0
def test_t009_dedup_by_event_id_and_commit(topic, events, publish, consume, offsets):
    event = events.full()
    deliveries = publish.duplicate(topic.name, event, key=b"dedup-key")
    assert all(delivery.ok for delivery in deliveries), deliveries

    messages = consume.from_beginning(topic.name, expected=2)
    result = consume.deduplicate(messages)

    assert len(result.processed) == 1
    assert len(result.duplicates) == 1
    assert result.unique_event_ids == {event.event_id}
    assert len(result.processed) == len(result.unique_event_ids)

    committed = offsets.committed_offsets(consume.group_id, topic.name)
    for partition in {message.partition for message in messages}:
        last_offset = max(
            message.offset for message in messages if message.partition == partition
        )
        assert committed[partition] == last_offset + 1
        assert result.committed_offsets[partition] == last_offset + 1
