from __future__ import annotations

import time

import pytest
from qase.pytest import qase

from .data.datasets import minimal_envelope

pytestmark = [pytest.mark.integration, pytest.mark.kafka, pytest.mark.consumer]


@qase.id(148)
@pytest.mark.p0
def test_t013_consumer_continues_during_temporary_broker_outage(
    make_consumer,
    fault_proxy,
    events,
    publish,
    offsets,
    topics,
):
    before = minimal_envelope(
        events,
        run_id="run-outage-before",
        at=0.0,
        message="before outage",
    )
    during = minimal_envelope(
        events,
        run_id="run-outage-during",
        at=1.0,
        message="during outage",
    )
    consumer = make_consumer(
        bootstrap_servers=fault_proxy.bootstrap_servers,
        consumer_order_window_ms=20,
    )
    consumer.start()
    assert consumer.wait_for_subscription(timeout=6.0)
    assert consumer.wait_for_available(True, timeout=6.0)

    before_record = publish.publish_event(before, topic_key="runs", partition=0)
    assert consumer.wait_for_events(1, timeout=6.0)
    assert offsets.wait_for_records(
        topics.group_id,
        [before_record],
        timeout=6.0,
    )
    buffer_before = consumer.buffer_events()

    fault_proxy.stop()
    publish.publish_event(during, topic_key="runs", partition=0)
    time.sleep(0.4)

    assert consumer.has_thread is True
    assert consumer.status.available is True
    assert consumer.received == [before.to_dict()]
    assert consumer.buffer_events() == buffer_before
    assert offsets.committed_offsets(
        topics.group_id,
        before_record.topic,
    ).get(0) == before_record.offset + 1

    fault_proxy.start()
    consumer.stop()


@qase.id(149)
@pytest.mark.p0
def test_t014_after_broker_recovery_processes_accumulated_and_new(
    make_consumer,
    fault_proxy,
    events,
    publish,
    offsets,
    topics,
):
    before = minimal_envelope(
        events,
        run_id="run-recovery",
        at=0.0,
        message="before outage",
    )
    during_one = minimal_envelope(
        events,
        run_id="run-recovery",
        at=1.0,
        message="during outage one",
    )
    during_two = minimal_envelope(
        events,
        run_id="run-recovery",
        at=2.0,
        message="during outage two",
    )
    after = minimal_envelope(
        events,
        run_id="run-recovery",
        at=3.0,
        message="after recovery",
    )
    consumer = make_consumer(
        bootstrap_servers=fault_proxy.bootstrap_servers,
        consumer_order_window_ms=20,
    )
    consumer.start()
    assert consumer.wait_for_subscription(timeout=6.0)
    assert consumer.wait_for_available(True, timeout=6.0)

    before_record = publish.publish_event(before, topic_key="runs", partition=0)
    assert consumer.wait_for_events(1, timeout=6.0)
    assert offsets.wait_for_records(
        topics.group_id,
        [before_record],
        timeout=6.0,
    )

    fault_proxy.stop()
    publish.publish_event(during_one, topic_key="runs", partition=0)
    publish.publish_event(during_two, topic_key="runs", partition=0)
    time.sleep(0.4)
    assert len(consumer.received) == 1
    assert consumer.status.available is True

    fault_proxy.start()
    after_record = publish.publish_event(after, topic_key="runs", partition=0)

    assert consumer.wait_for_events(4, timeout=12.0)
    expected_ids = [
        before.event_id,
        during_one.event_id,
        during_two.event_id,
        after.event_id,
    ]
    assert [item["event_id"] for item in consumer.received] == expected_ids
    assert len(consumer.buffer_events()) == 4
    assert offsets.wait_for_records(
        topics.group_id,
        [before_record, after_record],
        timeout=12.0,
    )
    assert consumer.status.available is True
    consumer.stop()
