from __future__ import annotations

import time

import pytest
from qase.pytest import qase

pytestmark = [pytest.mark.integration, pytest.mark.kafka, pytest.mark.producer]


@qase.id(134)
@pytest.mark.p0
def test_t029_disabled_broker_returns_disabled(make_producer, probe):
    producer = make_producer(
        enabled=False,
        health_check_interval_seconds=0.05,
    )
    outcome = producer.publish_minimal(run_id="run-disabled")
    result = outcome.result

    assert result.ok is False
    assert result.status == "disabled"
    assert result.attempts == 0
    assert result.topic == producer.topic_name("runs")
    assert producer.status.snapshot()["enabled"] is False
    assert producer.status.available is False
    assert producer.faults.produce_call_count == 0
    assert producer.faults.check_call_count == 0
    assert producer.errors == []
    assert producer.has_live_producer is False

    time.sleep(0.15)
    assert producer.faults.produce_call_count == 0
    assert producer.faults.check_call_count == 0
    assert producer.faults.check_results == []

    messages = probe.from_beginning(
        producer.topic_name("runs"),
        expected=1,
        timeout=0.3,
    )
    assert messages == []
