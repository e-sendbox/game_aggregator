from __future__ import annotations

import pytest
from qase.pytest import qase

from .data.datasets import all_event_types, full_envelope, minimal_envelope

pytestmark = [pytest.mark.integration, pytest.mark.kafka, pytest.mark.consumer]


@qase.id(136)
@pytest.mark.p0
def test_t001_consumer_start_subscribes_all_topics(
    make_consumer,
    topics,
):
    consumer = make_consumer()
    consumer.start()

    assert consumer.wait_for_subscription(timeout=6.0)
    assert consumer.wait_for_available(True, timeout=6.0)
    assert consumer.has_thread is True
    assert consumer.subscribed_topics == sorted(topics.all().values())
    assert consumer.errors == []


@qase.id(137)
@pytest.mark.p0
def test_t002_minimal_event_processed(make_consumer, events, publish):
    event = minimal_envelope(
        events,
        run_id="run-minimal",
        message="minimal",
    )
    consumer = make_consumer(consumer_order_window_ms=20)
    consumer.start()
    assert consumer.wait_for_subscription(timeout=6.0)

    publish.publish_event(event)

    assert consumer.wait_for_events(1, timeout=6.0)
    assert consumer.received == [event.to_dict()]
    assert consumer.buffer_events() == [event.to_dict()]
    assert consumer.errors == []


@qase.id(138)
@pytest.mark.p1
def test_t003_full_envelope_with_existing_group(
    make_consumer,
    events,
    publish,
    offsets,
    topics,
):
    consumer = make_consumer(
        group_id=topics.group_id,
        consumer_order_window_ms=20,
    )
    consumer.start()
    assert consumer.wait_for_subscription(timeout=6.0)

    seed = minimal_envelope(
        events,
        run_id="run-seed",
        message="seed",
    )
    seed_record = publish.publish_event(seed)
    assert consumer.wait_for_events(1, timeout=6.0)
    assert offsets.wait_for_records(
        topics.group_id,
        [seed_record],
        timeout=6.0,
    )
    consumer.stop()

    consumer_again = make_consumer(
        group_id=topics.group_id,
        consumer_order_window_ms=20,
    )
    consumer_again.start()
    assert consumer_again.wait_for_subscription(timeout=6.0)

    event = full_envelope(events, run_id="run-full", research_id=777)
    publish.publish_event(event)

    assert consumer_again.wait_for_events(1, timeout=6.0)
    assert consumer_again.received == [event.to_dict()]
    assert consumer_again.buffer_events() == [event.to_dict()]
    assert consumer_again.errors == []


@qase.id(139)
@pytest.mark.p0
def test_t004_all_event_types_from_six_topics(make_consumer, events, publish):
    items = all_event_types(events)
    expected = [event.to_dict() for _, event in items]
    consumer = make_consumer(consumer_order_window_ms=50)
    consumer.start()
    assert consumer.wait_for_subscription(timeout=6.0)

    publish.publish_events(items)

    assert consumer.wait_for_events(len(items), timeout=10.0)
    received = consumer.received
    assert len(received) == len(items)
    by_id = {item["event_id"]: item for item in received}
    assert set(by_id) == {item["event_id"] for item in expected}
    assert all(by_id[item["event_id"]] == item for item in expected)
    buffer_events = consumer.buffer_events()
    assert len(buffer_events) == len(items)
    buffer_by_id = {item["event_id"]: item for item in buffer_events}
    assert set(buffer_by_id) == {item["event_id"] for item in expected}
    assert all(buffer_by_id[item["event_id"]] == item for item in expected)
    assert consumer.errors == []
