from __future__ import annotations

import time

import pytest
from qase.pytest import qase

pytestmark = [pytest.mark.integration, pytest.mark.kafka, pytest.mark.producer]


@qase.id(119)
@pytest.mark.p0
def test_t017_periodic_check_keeps_unavailable(
    make_producer,
    fault_proxy,
    probe,
):
    producer = make_producer(
        bootstrap_servers=fault_proxy.bootstrap_servers,
        prime_available=False,
        delivery_timeout_seconds=0.3,
        health_check_interval_seconds=0.03,
        startup_timeout_seconds=0.5,
    )
    connected = producer.connect()
    assert connected.available is True

    fault_proxy.stop()
    setup = producer.publish_minimal(run_id="run-down")
    assert setup.result.status == "unavailable"
    assert setup.result.attempts == 3
    assert producer.status.available is False

    assert producer.faults.wait_until(
        lambda: len(producer.faults.check_results) >= 3,
        timeout=3.0,
    )
    periodic_results = producer.faults.check_results[1:]
    assert len(periodic_results) >= 2
    for result in periodic_results:
        assert result.available is False
        assert result.error_name
        assert result.error_code is not None
        assert result.error_text
    assert producer.status.available is False

    skipped = producer.publish_minimal(run_id="run-still-down")
    assert skipped.result.status == "unavailable"
    assert skipped.result.attempts == 0
    assert producer.faults.produce_call_count == 3

    messages = probe.from_beginning(
        producer.topic_name("runs"),
        expected=1,
        timeout=0.2,
    )
    assert messages == []


@qase.id(120)
@pytest.mark.p1
def test_t018_successful_check_resumes_from_current_point(
    make_producer,
    fault_proxy,
    probe,
):
    producer = make_producer(
        bootstrap_servers=fault_proxy.bootstrap_servers,
        prime_available=False,
        delivery_timeout_seconds=1.0,
        health_check_interval_seconds=0.03,
        startup_timeout_seconds=1.0,
    )
    assert producer.connect().available is True

    fault_proxy.stop()
    failed = producer.publish_minimal(
        run_id="run-old",
        message="old failed",
    )
    assert failed.result.status == "unavailable"
    assert failed.result.attempts == 3
    assert producer.status.available is False
    assert producer.faults.wait_until(
        lambda: len(producer.faults.check_results) >= 2,
        timeout=3.0,
    )

    fault_proxy.start()
    assert producer.faults.wait_for_status(True, timeout=5.0)
    checks_after_recovery = producer.faults.check_call_count
    time.sleep(0.1)
    assert producer.faults.check_call_count == checks_after_recovery

    resumed = producer.publish_event(
        "run.finished",
        run_id="run-new",
        message="new after recovery",
    )
    assert resumed.result.status == "delivered"
    assert resumed.result.attempts == 1
    assert producer.faults.produce_call_count == 4

    messages = probe.from_beginning(
        producer.topic_name("runs"),
        expected=None,
        timeout=1.0,
    )
    assert len(messages) == 1
    assert messages[0].event() == resumed.event
    delivered_ids = [message.event().event_id for message in messages]
    assert resumed.event.event_id in delivered_ids
    assert failed.event.event_id not in delivered_ids
    assert producer.errors
