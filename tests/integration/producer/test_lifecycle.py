from __future__ import annotations

import time

import pytest
from qase.pytest import qase

from .data.delivery_scripts import Deliver, DeliveryScript, Timeout

pytestmark = [pytest.mark.integration, pytest.mark.kafka, pytest.mark.producer]


@qase.id(133)
@pytest.mark.p1
def test_t028_close_stops_recovery_timer(
    make_producer,
    fault_proxy,
    probe,
):
    producer = make_producer(
        bootstrap_servers=fault_proxy.bootstrap_servers,
        prime_available=False,
        delivery_timeout_seconds=1.0,
        health_check_interval_seconds=0.1,
        startup_timeout_seconds=0.5,
        script=DeliveryScript(
            [Deliver(), Timeout(), Timeout(), Timeout()]
        ),
    )
    connected = producer.connect()
    assert connected.available is True
    checks_after_connect = len(producer.faults.check_results)

    delivered = producer.publish_minimal(
        run_id="run-lifecycle",
        message="before close",
    )
    assert delivered.result.status == "delivered"
    assert delivered.result.attempts == 1
    assert producer.has_live_producer is True
    assert producer.faults.flush_call_count == 0
    assert producer.faults.flush_calls == []

    pending_event = producer.build_event(
        "game.updated",
        run_id="run-flush",
        message="pending flush",
    )
    buffered_delivery = producer.queue_buffered_event(pending_event)
    assert not buffered_delivery.is_set()
    assert producer.faults.flush_calls == []

    producer.flush(timeout=1.25)
    assert buffered_delivery.wait(2.0)
    assert producer.faults.flush_calls == [1.25]
    assert producer.has_live_producer is True
    flushed_messages = probe.from_beginning(
        producer.topic_name("game_cards"),
        expected=1,
    )
    assert len(flushed_messages) == 1
    assert flushed_messages[0].event() == pending_event

    fault_proxy.stop()
    failed = producer.publish_full(
        run_id="run-lifecycle",
        message="unavailable before close",
    )
    assert failed.result.status == "unavailable"
    assert failed.result.attempts == 3
    assert producer.status.available is False

    assert producer.faults.wait_for_check_results(
        checks_after_connect + 1,
        timeout=3.0,
    )
    assert producer.faults.check_results[-1].available is False
    assert producer.status.available is False

    producer.flush(timeout=2.0)
    assert producer.faults.flush_calls == [1.25, 2.0]
    assert producer.has_live_producer is True

    producer.close()
    assert producer.has_live_producer is False
    assert producer.faults.flush_calls == [1.25, 2.0, 5.0, 5.0]
    results_after_close = len(producer.faults.check_results)
    time.sleep(0.25)
    assert len(producer.faults.check_results) == results_after_close

    messages = probe.from_beginning(
        producer.topic_name("runs"),
        expected=1,
    )
    assert len(messages) == 1
    assert messages[0].event() == delivered.event
    assert producer.errors
