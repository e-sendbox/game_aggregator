from __future__ import annotations

import pytest
from qase.pytest import qase

from .data.datasets import make_event, minimal_envelope

pytestmark = [pytest.mark.integration, pytest.mark.kafka, pytest.mark.consumer]


@qase.id(144)
@pytest.mark.p0
def test_t009_duplicate_event_id_consecutive(
    make_consumer,
    events,
    publish,
    offsets,
    topics,
):
    event = minimal_envelope(
        events,
        run_id="run-dedup-consecutive",
        message="duplicate",
    )
    consumer = make_consumer(consumer_order_window_ms=20)
    consumer.start()
    assert consumer.wait_for_subscription(timeout=6.0)

    first = publish.publish_event(event, topic_key="runs", partition=0)
    second = publish.publish_event(event, topic_key="runs", partition=0)

    assert offsets.wait_for_committed(
        topics.group_id,
        first.topic,
        {0: second.offset + 1},
        timeout=6.0,
    )[0] == second.offset + 1
    assert consumer.wait_for_events(1, timeout=6.0)
    assert len(consumer.received) == 1
    assert consumer.received[0]["event_id"] == event.event_id
    assert len(consumer.buffer_events()) == 1
    assert consumer.errors == []


@qase.id(145)
@pytest.mark.p1
def test_t010_duplicate_event_id_after_other_events(
    make_consumer,
    events,
    publish,
    offsets,
    topics,
):
    target = minimal_envelope(
        events,
        run_id="run-dedup-target",
        message="target",
    )
    other = make_event(
        events,
        "run.started",
        run_id="run-dedup-other",
        at=1.0,
        message="other",
    )
    consumer = make_consumer(consumer_order_window_ms=20)
    consumer.start()
    assert consumer.wait_for_subscription(timeout=6.0)

    first = publish.publish_event(target, topic_key="runs", partition=0)
    second = publish.publish_event(other, topic_key="runs", partition=0)
    third = publish.publish_event(target, topic_key="runs", partition=0)

    assert offsets.wait_for_committed(
        topics.group_id,
        first.topic,
        {0: third.offset + 1},
        timeout=6.0,
    )[0] == third.offset + 1
    assert consumer.wait_for_events(2, timeout=6.0)
    ids = [item["event_id"] for item in consumer.received]
    assert len(consumer.received) == 2
    assert target.event_id in ids
    assert other.event_id in ids
    assert ids.count(target.event_id) == 1
    assert len(consumer.buffer_events()) == 2
    assert consumer.errors == []
