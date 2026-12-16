from __future__ import annotations

import threading
import time

import pytest
from qase.pytest import qase

from .data.delivery_scripts import (
    Deliver,
    DeliveryScript,
    Reject,
    Timeout,
    broker_error,
)

pytestmark = [pytest.mark.integration, pytest.mark.kafka, pytest.mark.producer]


@qase.id(110)
@pytest.mark.p0
def test_t012_timeout_first_attempt_retries_same_event(make_producer, probe):
    started = threading.Event()
    release = threading.Event()
    script = DeliveryScript(
        [
            Timeout(),
            Deliver(gate=release, started=started),
            Deliver(),
        ]
    )
    producer = make_producer(
        delivery_timeout_seconds=1.0,
        script=script,
    )
    first_event = producer.build_full(run_id="run-retry-1")
    second_event = producer.build_minimal(
        run_id="run-retry-1",
        message="second event",
    )
    results: dict[str, object] = {}

    def publish(name: str, event) -> None:
        results[name] = producer.publish_envelope(event)

    first_thread = threading.Thread(
        target=publish,
        args=("first", first_event),
    )
    first_thread.start()
    assert started.wait(3.0)
    second_thread = threading.Thread(
        target=publish,
        args=("second", second_event),
    )
    second_thread.start()
    time.sleep(0.05)
    try:
        assert producer.faults.produce_call_count == 2
        assert second_thread.is_alive()
    finally:
        release.set()
    first_thread.join(3.0)
    second_thread.join(3.0)

    assert not first_thread.is_alive()
    assert not second_thread.is_alive()
    result = results["first"]
    second_result = results["second"]
    assert result.ok is True
    assert result.status == "delivered"
    assert result.attempts == 2
    assert result.topic == producer.topic_name("runs")
    assert second_result.ok is True
    assert second_result.status == "delivered"
    assert second_result.attempts == 1

    assert producer.faults.produce_call_count == 3
    calls = producer.faults.produce_calls
    assert calls[0].value == calls[1].value
    assert calls[0].key == calls[1].key == b"run-retry-1"
    assert calls[2].key == b"run-retry-1"
    assert calls[2].value != calls[1].value
    assert producer.faults.check_call_count == 0

    messages = probe.from_beginning(producer.topic_name("runs"), expected=2)
    assert len(messages) == 2
    assert [message.event().event_id for message in messages] == [
        first_event.event_id,
        second_event.event_id,
    ]
    assert messages[0].event() == first_event
    assert messages[1].event() == second_event
    assert producer.errors == []


@qase.id(111)
@pytest.mark.p0
def test_t013_retry_confirmation_returns_delivered(make_producer, probe):
    script = DeliveryScript(
        [
            Timeout(),
            Reject(broker_error("_TRANSPORT")),
            Deliver(),
        ]
    )
    producer = make_producer(
        delivery_timeout_seconds=1.0,
        script=script,
    )
    outcome = producer.publish_minimal(run_id="run-retry-2")
    result = outcome.result

    assert result.ok is True
    assert result.status == "delivered"
    assert result.attempts == 3
    assert result.topic == producer.topic_name("runs")
    assert result.partition in (0, 1)
    assert result.offset is not None
    assert producer.faults.produce_call_count == 3
    assert producer.faults.check_call_count == 0

    next_outcome = producer.publish_minimal(
        run_id="run-retry-2",
        message="after retry",
    )
    assert next_outcome.result.status == "delivered"
    assert next_outcome.result.attempts == 1
    assert producer.faults.produce_call_count == 4

    messages = probe.from_beginning(producer.topic_name("runs"), expected=2)
    assert len(messages) == 2
    assert [message.event().event_id for message in messages] == [
        outcome.event.event_id,
        next_outcome.event.event_id,
    ]
    assert messages[0].event() == outcome.event
    assert messages[1].event() == next_outcome.event
    assert producer.errors == []


@qase.id(112)
@pytest.mark.p0
def test_t014_three_timeouts_enter_unavailable(
    make_producer,
    fault_proxy,
    probe,
):
    producer = make_producer(
        bootstrap_servers=fault_proxy.bootstrap_servers,
        prime_available=False,
        delivery_timeout_seconds=0.3,
        health_check_interval_seconds=60.0,
        startup_timeout_seconds=0.5,
    )
    connected = producer.connect()
    assert connected.available is True
    assert producer.status.available is True

    fault_proxy.stop()
    outcome = producer.publish_full(run_id="run-timeout")
    result = outcome.result

    assert result.ok is False
    assert result.status == "unavailable"
    assert result.attempts == 3
    assert result.error_name == "_MSG_TIMED_OUT"
    assert producer.status.available is False
    assert producer.faults.produce_call_count == 3
    assert any("3 attempts" in error for error in producer.errors)

    messages = probe.from_beginning(
        producer.topic_name("runs"),
        expected=1,
        timeout=0.3,
    )
    assert messages == []


@qase.id(113)
@pytest.mark.p1
def test_t015_retry_preserves_event_payload(make_producer, probe):
    script = DeliveryScript([Timeout(), Deliver()])
    producer = make_producer(
        delivery_timeout_seconds=1.0,
        script=script,
    )
    outcome = producer.publish_special(run_id="run-retry-payload")
    result = outcome.result

    assert result.ok is True
    assert result.status == "delivered"
    assert result.attempts == 2
    calls = producer.faults.produce_calls
    assert len(calls) == 2
    assert calls[0].value == calls[1].value == outcome.event.to_bytes()

    messages = probe.from_beginning(producer.topic_name("comments"), expected=1)
    assert len(messages) == 1
    assert messages[0].event() == outcome.event
    assert "😀" in messages[0].value.decode("utf-8")
