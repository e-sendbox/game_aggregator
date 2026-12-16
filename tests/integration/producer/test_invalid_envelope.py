from __future__ import annotations

import pytest
from qase.pytest import qase

pytestmark = [pytest.mark.integration, pytest.mark.kafka, pytest.mark.producer]


@qase.id(121)
@pytest.mark.p0
def test_t019_envelope_errors_return_invalid_and_next_event_delivers(
    producer,
    probe,
):
    unknown = producer.publish_unknown_event_type(
        "unknown.event",
        run_id="run-invalid",
    )
    assert unknown.ok is False
    assert unknown.status == "invalid"
    assert unknown.attempts == 0
    assert unknown.error_name == "ValueError"
    assert producer.faults.produce_call_count == 0

    serialization = producer.publish_invalid_serialization(run_id="run-invalid")
    assert serialization.ok is False
    assert serialization.status == "invalid"
    assert serialization.attempts == 0
    assert serialization.error_name == "TypeError"
    assert producer.faults.produce_call_count == 0
    assert len(producer.errors) >= 2

    accepted = producer.publish_minimal(
        run_id="run-accepted",
        message="accepted",
    )
    assert accepted.result.status == "delivered"
    assert accepted.result.attempts == 1
    assert producer.faults.produce_call_count == 1

    messages = probe.from_beginning(
        producer.topic_name("runs"),
        expected=1,
    )
    assert len(messages) == 1
    assert messages[0].event() == accepted.event
