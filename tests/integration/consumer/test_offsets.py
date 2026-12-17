from __future__ import annotations

import time

import pytest
from qase.pytest import qase

from .data.datasets import large_batch, minimal_envelope, restart_batch

pytestmark = [pytest.mark.integration, pytest.mark.kafka, pytest.mark.consumer]


@qase.id(146)
@pytest.mark.p1
def test_t011_large_batch_buffer_and_offsets(
    make_consumer,
    events,
    publish,
    offsets,
    topics,
):
    batch = large_batch(events, count=600, run_id="run-large")
    consumer = make_consumer(consumer_order_window_ms=20)
    consumer.start()
    assert consumer.wait_for_subscription(timeout=6.0)

    delivered = publish.publish_many_events(
        batch,
        topic_key="runs",
        partition=0,
    )
    assert delivered == 600

    assert consumer.wait_for_events(600, timeout=45.0)
    received = consumer.received
    assert len(received) == 600
    assert {item["event_id"] for item in received} == {
        event.event_id for event in batch
    }
    buffer_events = consumer.buffer_events(limit=1000)
    assert len(buffer_events) == 500
    assert [item["event_id"] for item in buffer_events] == [
        event.event_id for event in batch[-500:]
    ]
    committed = offsets.wait_for_committed(
        topics.group_id,
        topics.topic_name("runs"),
        {0: 600},
        timeout=45.0,
    )
    assert committed.get(0) == 600
    assert consumer.errors == []


@qase.id(155)
@pytest.mark.p1
def test_t020_messages_accumulate_while_consumer_stopped(
    make_consumer,
    events,
    publish,
    offsets,
    topics,
):
    batch = restart_batch(
        events,
        run_id="run-accumulate",
        count=3,
        message_prefix="accumulate",
    )
    consumer = make_consumer()
    assert consumer.has_thread is False
    assert consumer.has_consumer is False

    delivered = publish.publish_many_events(
        batch,
        topic_key="runs",
        partition=0,
    )
    assert delivered == 3
    topic = topics.topic_name("runs")
    end_offsets = offsets.end_offsets(topic)
    assert end_offsets.get(0, 0) >= 3
    assert offsets.committed_offsets(topics.group_id, topic) == {}
    assert consumer.received == []
    assert consumer.errors == []


@qase.id(156)
@pytest.mark.p0
def test_t021_restart_same_group_processes_accumulated_batch(
    make_consumer,
    events,
    publish,
    offsets,
    topics,
):
    topic = topics.topic_name("runs")
    seed = minimal_envelope(
        events,
        run_id="run-catchup-seed",
        message="seed before downtime",
    )
    consumer_first = make_consumer(
        group_id=topics.group_id,
        consumer_order_window_ms=20,
    )
    consumer_first.start()
    assert consumer_first.wait_for_subscription(timeout=6.0)
    seed_record = publish.publish_event(
        seed,
        topic_key="runs",
        partition=0,
    )
    assert consumer_first.wait_for_events(1, timeout=10.0)
    assert offsets.wait_for_committed(
        topics.group_id,
        topic,
        {seed_record.partition: seed_record.offset + 1},
        timeout=10.0,
    ).get(seed_record.partition) == seed_record.offset + 1
    consumer_first.stop()

    batch = restart_batch(
        events,
        run_id="run-catchup",
        count=3,
        start_at=10.0,
        message_prefix="catchup",
    )
    backlog_records = publish.publish_events(
        [("runs", event) for event in batch],
        partitions=[0, 0, 0],
    )
    consumer = make_consumer(
        group_id=topics.group_id,
        consumer_order_window_ms=20,
    )
    consumer.start()

    assert consumer.wait_for_events(3, timeout=10.0)
    assert [item["event_id"] for item in consumer.received] == [
        event.event_id for event in batch
    ]
    last_record = backlog_records[-1]
    committed = offsets.wait_for_committed(
        topics.group_id,
        topic,
        {last_record.partition: last_record.offset + 1},
        timeout=10.0,
    )
    assert committed.get(last_record.partition) == last_record.offset + 1
    assert len(consumer.buffer_events()) == 3
    assert consumer.errors == []


@qase.id(157)
@pytest.mark.p1
def test_t022_restart_does_not_reread_committed_events(
    make_consumer,
    events,
    publish,
    offsets,
    topics,
):
    first_batch = restart_batch(
        events,
        run_id="run-repeat-first",
        count=2,
        message_prefix="first",
    )
    consumer_first = make_consumer(
        group_id=topics.group_id,
        consumer_order_window_ms=20,
    )
    consumer_first.start()
    assert consumer_first.wait_for_subscription(timeout=6.0)

    publish.publish_many_events(first_batch, topic_key="runs", partition=0)
    assert consumer_first.wait_for_events(2, timeout=10.0)
    committed = offsets.wait_for_committed(
        topics.group_id,
        topics.topic_name("runs"),
        {0: 2},
        timeout=10.0,
    )
    assert committed.get(0) == 2
    consumer_first.stop()

    second_batch = restart_batch(
        events,
        run_id="run-repeat-second",
        count=2,
        start_at=10.0,
        message_prefix="second",
    )
    publish.publish_many_events(second_batch, topic_key="runs", partition=0)

    consumer_second = make_consumer(
        group_id=topics.group_id,
        consumer_order_window_ms=20,
    )
    consumer_second.start()
    assert consumer_second.wait_for_events(2, timeout=10.0)
    assert [item["event_id"] for item in consumer_second.received] == [
        event.event_id for event in second_batch
    ]
    assert offsets.wait_for_committed(
        topics.group_id,
        topics.topic_name("runs"),
        {0: 4},
        timeout=10.0,
    ).get(0) == 4
    consumer_second.stop()

    consumer_third = make_consumer(
        group_id=topics.group_id,
        consumer_order_window_ms=20,
    )
    consumer_third.start()
    assert consumer_third.wait_for_subscription(timeout=6.0)
    time.sleep(0.3)
    assert consumer_third.received == []
    assert consumer_third.buffer_events() == []
    assert offsets.committed_offsets(
        topics.group_id,
        topics.topic_name("runs"),
    ).get(0) == 4
    assert consumer_third.errors == []
