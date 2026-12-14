from __future__ import annotations

import pytest

from tests.integration.kafka.data.factories import EVENT_TYPES

pytestmark = [pytest.mark.integration, pytest.mark.kafka]


def _assert_deliveries_ok(deliveries) -> None:
    for delivery in deliveries:
        assert delivery.ok, (
            f"delivery failed: {delivery.error_name}: {delivery.error_text}"
        )


def _assert_round_trip(message, event) -> None:
    assert message.event.to_dict() == event.to_dict()


# T-001,functional,A-01,S-01,D-01,"G-01,G-02","A-01;S-01;D-01;G-01,G-02",P0,Минимальный конверт подтверждён и прошёл без искажений,planned
@pytest.mark.p0
def test_t001_publish_minimal_envelope(topic, events, publish, consume):
    event = events.minimal()
    delivery = publish.event(topic.name, event)
    assert delivery.ok, f"{delivery.error_name}: {delivery.error_text}"

    consume.assign_beginning(topic.name, topic.partition_ids)
    messages = consume.read_until(1)
    assert len(messages) == 1
    _assert_round_trip(messages[0], event)


# T-002,functional,A-01,S-01,D-02,"G-01,G-02","A-01;S-01;D-02;G-01,G-02",P0,Полный конверт подтверждён и прошёл без искажений,planned
@pytest.mark.p0
def test_t002_publish_full_envelope(topic, events, publish, consume):
    event = events.full()
    delivery = publish.event(topic.name, event)
    assert delivery.ok, f"{delivery.error_name}: {delivery.error_text}"

    consume.assign_beginning(topic.name, topic.partition_ids)
    messages = consume.read_until(1)
    assert len(messages) == 1
    _assert_round_trip(messages[0], event)


# T-003,functional,A-01,S-09,D-03,"G-01,G-27","A-01;S-09;D-03;G-01,G-27",P0,Все типы событий публикуются с подтверждением,planned
@pytest.mark.p0
def test_t003_publish_all_event_types(topic, events, publish, consume):
    batch = [events.typed(event_type) for event_type in EVENT_TYPES]
    deliveries = publish.batch(topic.name, batch)
    _assert_deliveries_ok(deliveries)

    consume.assign_beginning(topic.name, topic.partition_ids)
    messages = consume.read_until(len(batch))
    assert len(messages) == len(batch)
    assert {message.event.event_type for message in messages} == set(EVENT_TYPES)
    for message in messages:
        original = next(
            event for event in batch if event.event_id == message.event.event_id
        )
        _assert_round_trip(message, original)


# T-004,functional,A-01,S-01,D-09,"G-01,G-02,G-28","A-01;S-01;D-09;G-01,G-02,G-28",P1,Спецсимволы и вложенный JSON не искажаются,planned
@pytest.mark.p1
def test_t004_publish_special_chars_and_nested_json(topic, events, publish, consume):
    event = events.special_chars()
    delivery = publish.event(topic.name, event)
    assert delivery.ok, f"{delivery.error_name}: {delivery.error_text}"

    consume.assign_beginning(topic.name, topic.partition_ids)
    messages = consume.read_until(1)
    assert len(messages) == 1
    _assert_round_trip(messages[0], event)
    assert "🎮" in messages[0].event.message


# T-005,functional,A-01,S-18,D-07,"G-01,G-02,G-16","A-01;S-18;D-07;G-01,G-02,G-16",P1,Headers сохраняются при публикации и чтении,planned
@pytest.mark.p1
def test_t005_publish_headers_round_trip(topic, events, publish, consume, headers):
    event = events.minimal()
    delivery = publish.event(topic.name, event, headers=headers)
    assert delivery.ok, f"{delivery.error_name}: {delivery.error_text}"

    consume.assign_beginning(topic.name, topic.partition_ids)
    messages = consume.read_until(1)
    assert len(messages) == 1
    assert messages[0].headers == headers
    _assert_round_trip(messages[0], event)


# T-006,functional,A-01,S-20,D-04,"G-01,G-03","A-01;S-20;D-04;G-01,G-03",P0,Ключевые события одного ключа идут в одну партицию,planned
@pytest.mark.p0
def test_t006_keyed_events_use_single_partition(topic, events, publish, consume):
    batch = events.batch(20)
    deliveries = publish.batch(topic.name, batch, key="same-key")
    _assert_deliveries_ok(deliveries)
    partitions = {delivery.partition for delivery in deliveries}
    assert len(partitions) == 1

    consume.assign_beginning(topic.name, topic.partition_ids)
    messages = consume.read_until(len(batch))
    assert len(messages) == len(batch)
    assert {message.partition for message in messages} == partitions


# T-007,functional,A-01,S-20,D-05,"G-01,G-03","A-01;S-20;D-05;G-01,G-03",P0,Бесключевые события распределяются по обеим партициям,planned
@pytest.mark.p0
def test_t007_keyless_events_are_distributed(topic, events, publish, consume):
    batch = events.batch(50)
    deliveries = publish.batch(topic.name, batch)
    _assert_deliveries_ok(deliveries)
    assert {delivery.partition for delivery in deliveries} == {0, 1}

    consume.assign_beginning(topic.name, topic.partition_ids)
    messages = consume.read_until(len(batch))
    assert len(messages) == len(batch)
    assert {message.partition for message in messages} == {0, 1}


# T-008,functional,A-02,S-22,D-06,"G-01,G-02,G-29","A-02;S-22;D-06;G-01,G-02,G-29",P1,Повторная публикация подтверждена и создаёт вторую запись,planned
@pytest.mark.p1
def test_t008_repeated_publish_creates_second_record(topic, events, publish, consume):
    event = events.full()
    deliveries = publish.duplicate(topic.name, event)
    assert len(deliveries) == 2
    _assert_deliveries_ok(deliveries)
    assert all(delivery.offset is not None for delivery in deliveries)

    consume.assign_beginning(topic.name, topic.partition_ids)
    messages = consume.read_until(2)
    assert len(messages) == 2
    assert {message.event.event_id for message in messages} == {event.event_id}
    for message in messages:
        _assert_round_trip(message, event)
