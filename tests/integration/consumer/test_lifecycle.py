from __future__ import annotations

import pytest
from qase.pytest import qase

from .data.datasets import minimal_envelope

pytestmark = [pytest.mark.integration, pytest.mark.kafka, pytest.mark.consumer]


@qase.id(147)
@pytest.mark.p1
def test_t012_stop_closes_consumer_and_saves_offsets(
    make_consumer,
    events,
    publish,
    offsets,
    topics,
):
    event = minimal_envelope(
        events,
        run_id="run-stop",
        message="before stop",
    )
    consumer = make_consumer(consumer_order_window_ms=20)
    consumer.start()
    assert consumer.wait_for_subscription(timeout=6.0)

    record = publish.publish_event(event, topic_key="runs", partition=0)
    assert consumer.wait_for_events(1, timeout=6.0)

    consumer.stop()
    assert consumer.has_thread is False
    assert consumer.has_consumer is False

    consumer.stop_twice()
    assert consumer.has_thread is False
    assert consumer.has_consumer is False
    assert offsets.wait_for_committed(
        topics.group_id,
        topics.topic_name("runs"),
        {0: record.offset + 1},
        timeout=6.0,
    )[0] == record.offset + 1
    assert consumer.errors == []


@qase.id(154)
@pytest.mark.p0
def test_t019_disabled_broker_does_not_start_thread(make_consumer):
    consumer = make_consumer(
        enabled=False,
        bootstrap_servers="127.0.0.1:1",
    )
    consumer.start()
    assert consumer.has_thread is False
    assert consumer.has_consumer is False
    assert consumer.subscribed_topics is None
    status = consumer.status_snapshot
    assert status["enabled"] is False
    assert status["available"] is False
    assert status["last_check_at"] is None
    assert consumer.received == []
    assert consumer.errors == []
    consumer.stop()
    assert consumer.has_thread is False
    assert consumer.has_consumer is False
