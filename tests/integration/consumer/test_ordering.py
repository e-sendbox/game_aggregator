from __future__ import annotations

import time

import pytest
from qase.pytest import qase

from .data.datasets import (
    barrier_batch,
    cross_topic_batch,
    pipeline_batch,
    shuffled_stage_with_neighbor_events,
)

pytestmark = [pytest.mark.integration, pytest.mark.kafka, pytest.mark.consumer]


def _event_ids(items_or_events):
    result = []
    for item in items_or_events:
        if isinstance(item, tuple):
            result.append(item[1].event_id)
        elif isinstance(item, dict):
            result.append(item["event_id"])
        else:
            result.append(item.event_id)
    return result


@qase.id(140)
@pytest.mark.p0
def test_t005_pipeline_batch_order_and_offsets(
    make_consumer,
    events,
    publish,
    offsets,
    topics,
):
    items = pipeline_batch(events)
    expected_ids = _event_ids(items)
    consumer = make_consumer(consumer_order_window_ms=50)
    consumer.start()
    assert consumer.wait_for_subscription(timeout=6.0)

    records = publish.publish_events(items)

    assert consumer.wait_for_events(len(items), timeout=10.0)
    assert _event_ids(consumer.received) == expected_ids
    assert _event_ids(consumer.buffer_events()) == expected_ids
    assert offsets.wait_for_records(
        topics.group_id,
        records,
        timeout=10.0,
    )
    assert consumer.errors == []


@qase.id(141)
@pytest.mark.p1
def test_t006_stage_barrier_holds_updates_until_add_finished(
    make_consumer,
    events,
    publish,
):
    batches = barrier_batch(events)
    prefix_and_updates = batches["add_prefix"] + batches["update_events"]
    finish = batches["add_finish"]
    expected_ids = _event_ids(
        batches["add_prefix"] + finish + batches["update_events"]
    )
    consumer = make_consumer(consumer_order_window_ms=1000)
    consumer.start()
    assert consumer.wait_for_subscription(timeout=6.0)

    publish.publish_events(prefix_and_updates)
    assert consumer.wait_for_events(1, timeout=6.0)
    time.sleep(0.2)
    first_ids = _event_ids(batches["add_prefix"][:1])
    assert _event_ids(consumer.received) == first_ids
    assert _event_ids(consumer.buffer_events()) == first_ids
    assert not any(
        item["event_type"] == "game.updated"
        for item in consumer.received
    )
    assert not any(
        item["event_type"] == "game.updated"
        for item in consumer.buffer_events()
    )

    publish.publish_events(finish)

    total = len(prefix_and_updates) + len(finish)
    assert consumer.wait_for_events(total, timeout=10.0)
    assert _event_ids(consumer.received) == expected_ids
    assert _event_ids(consumer.buffer_events()) == expected_ids
    assert consumer.errors == []


@qase.id(142)
@pytest.mark.p1
def test_t007_order_across_topics_and_partitions(
    make_consumer,
    events,
    publish,
):
    items = cross_topic_batch(events)
    expected_ids = _event_ids(items)
    partitions = [index % 2 for index in range(len(items))]
    consumer = make_consumer(consumer_order_window_ms=50)
    consumer.start()
    assert consumer.wait_for_subscription(timeout=6.0)

    records = publish.publish_events(items, partitions=partitions)

    assert {record.partition for record in records} == {0, 1}
    assert len({record.topic for record in records}) >= 2
    assert consumer.wait_for_events(len(items), timeout=10.0)
    assert _event_ids(consumer.received) == expected_ids
    assert consumer.errors == []


@qase.id(143)
@pytest.mark.p1
def test_t008_read_events_from_different_topics_and_partitions(
    make_consumer,
    events,
    publish,
):
    items = cross_topic_batch(events, run_id="run-cross-partitions")
    expected_ids = _event_ids(items)
    partitions = [(index + 1) % 2 for index in range(len(items))]
    consumer = make_consumer(consumer_order_window_ms=50)
    consumer.start()
    assert consumer.wait_for_subscription(timeout=6.0)

    records = publish.publish_events(items, partitions=partitions)

    assert {record.partition for record in records} == {0, 1}
    assert consumer.wait_for_events(len(items), timeout=10.0)
    assert _event_ids(consumer.received) == expected_ids
    assert consumer.errors == []


@qase.id(158)
def test_t023_shuffled_events_within_single_stage(make_consumer, events, publish):
    items = shuffled_stage_with_neighbor_events(events)
    expected = [event for _, event in items]
    expected_ids = {event.event_id for event in expected}
    enrich_ids = {
        event.event_id for event in expected if event.stage == "enrich"
    }
    comments_ids = {
        event.event_id for event in expected if event.stage == "comments"
    }
    consumer = make_consumer(consumer_order_window_ms=1000)
    consumer.start()
    assert consumer.wait_for_subscription(timeout=6.0)

    publish.publish_events(items)

    assert consumer.wait_for_events(len(items), timeout=12.0)
    received = consumer.received
    assert len(received) == len(items)
    assert {item["event_id"] for item in received} == expected_ids
    received_stages = [item["stage"] for item in received]
    assert received_stages == ["enrich"] * len(enrich_ids) + [
        "comments"
    ] * len(comments_ids)
    assert {item["event_id"] for item in received[: len(enrich_ids)]} == (
        enrich_ids
    )
    assert {
        item["event_id"] for item in received[len(enrich_ids) :]
    } == comments_ids

    buffer_events = consumer.buffer_events()
    assert len(buffer_events) == len(items)
    assert {item["event_id"] for item in buffer_events} == expected_ids
    buffer_stages = [item["stage"] for item in buffer_events]
    assert buffer_stages == ["enrich"] * len(enrich_ids) + [
        "comments"
    ] * len(comments_ids)
    assert {item["event_id"] for item in buffer_events[: len(enrich_ids)]} == (
        enrich_ids
    )
    assert {
        item["event_id"] for item in buffer_events[len(enrich_ids) :]
    } == comments_ids
    assert consumer.errors == []
