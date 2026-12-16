from __future__ import annotations

import pytest
from confluent_kafka import KafkaError, KafkaException
from qase.pytest import qase

from .data.delivery_scripts import (
    Deliver,
    DeliveryScript,
    Raise,
    Reject,
    Timeout,
    broker_error,
)

pytestmark = [pytest.mark.integration, pytest.mark.kafka, pytest.mark.producer]


@qase.id(114)
@pytest.mark.p1
def test_t006_message_rejections_skip_event_and_continue(make_producer, probe):
    script = DeliveryScript(
        [
            Deliver(),
            Deliver(),
            Reject(broker_error("INVALID_MSG")),
            Deliver(),
            Reject(broker_error("INVALID_MSG_SIZE")),
            Deliver(),
        ]
    )
    producer = make_producer(script=script)
    oversized = producer.build_event(
        "run.started",
        run_id="run-reject-oversize",
        message="oversized",
        data={"blob": "x" * 2_000_000},
    )

    rejected = producer.publish_envelope(oversized)

    assert rejected.ok is False
    assert rejected.status == "rejected"
    assert rejected.attempts == 1
    assert rejected.error_name == "MSG_SIZE_TOO_LARGE"
    assert producer.status.available is True
    assert producer.faults.produce_call_count == 1
    assert any("MSG_SIZE_TOO_LARGE" in error for error in producer.errors)

    accepted = producer.publish_minimal(
        run_id="run-accept-after-reject",
        message="accepted",
    )
    assert accepted.result.status == "delivered"
    assert accepted.result.attempts == 1
    assert producer.faults.produce_call_count == 2

    rejected_invalid_msg = producer.publish_minimal(
        run_id="run-reject-invalid-msg",
        message="invalid msg",
    )
    assert rejected_invalid_msg.result.ok is False
    assert rejected_invalid_msg.result.status == "rejected"
    assert rejected_invalid_msg.result.attempts == 1
    assert rejected_invalid_msg.result.error_name == "INVALID_MSG"
    assert producer.status.available is True
    assert producer.faults.produce_call_count == 3
    assert any("INVALID_MSG" in error for error in producer.errors)

    accepted_after_invalid_msg = producer.publish_minimal(
        run_id="run-accept-after-invalid-msg",
        message="accepted after invalid msg",
    )
    assert accepted_after_invalid_msg.result.status == "delivered"
    assert accepted_after_invalid_msg.result.attempts == 1
    assert producer.faults.produce_call_count == 4

    rejected_invalid_size = producer.publish_minimal(
        run_id="run-reject-invalid-size",
        message="invalid size",
    )
    assert rejected_invalid_size.result.ok is False
    assert rejected_invalid_size.result.status == "rejected"
    assert rejected_invalid_size.result.attempts == 1
    assert rejected_invalid_size.result.error_name == "INVALID_MSG_SIZE"
    assert producer.status.available is True
    assert producer.faults.produce_call_count == 5
    assert any("INVALID_MSG_SIZE" in error for error in producer.errors)

    accepted_after_invalid_size = producer.publish_minimal(
        run_id="run-accept-after-invalid-size",
        message="accepted after invalid size",
    )
    assert accepted_after_invalid_size.result.status == "delivered"
    assert accepted_after_invalid_size.result.attempts == 1
    assert producer.faults.produce_call_count == 6
    assert producer.errors

    delivered_events = [
        accepted.event,
        accepted_after_invalid_msg.event,
        accepted_after_invalid_size.event,
    ]
    messages = probe.from_beginning(
        producer.topic_name("runs"),
        expected=len(delivered_events),
    )
    expected_by_id = {event.event_id: event for event in delivered_events}
    assert len(messages) == len(delivered_events)
    assert {message.event().event_id for message in messages} == set(
        expected_by_id
    )
    assert all(
        message.event() == expected_by_id[message.event().event_id]
        for message in messages
    )


@qase.id(115)
@pytest.mark.p0
def test_t031_authorization_and_topic_rejections_return_rejected(
    make_producer,
    probe,
):
    error_names = (
        "TOPIC_AUTHORIZATION_FAILED",
        "UNKNOWN_TOPIC_OR_PART",
        "CLUSTER_AUTHORIZATION_FAILED",
    )
    script = DeliveryScript(
        [
            step
            for name in error_names
            for step in (
                Raise(
                    KafkaException(
                        KafkaError(getattr(KafkaError, name))
                    )
                ),
                Deliver(),
            )
        ]
    )
    producer = make_producer(script=script)
    delivered_events = []

    for index, error_name in enumerate(error_names):
        rejected = producer.publish_minimal(
            run_id=f"run-auth-reject-{index}",
            message="rejected",
        )
        assert rejected.result.status == "rejected"
        assert rejected.result.attempts == 1
        assert rejected.result.error_name == error_name
        assert producer.status.available is True

        accepted = producer.publish_minimal(
            run_id=f"run-auth-accept-{index}",
            message="accepted",
        )
        assert accepted.result.status == "delivered"
        delivered_events.append(accepted.event)

    assert producer.faults.produce_call_count == len(error_names) * 2
    assert len(producer.errors) == len(error_names)

    messages = probe.from_beginning(
        producer.topic_name("runs"),
        expected=len(delivered_events),
    )
    assert [message.event().event_id for message in messages] == [
        event.event_id for event in delivered_events
    ]


@qase.id(116)
@pytest.mark.p1
def test_t032_rejection_on_retry_returns_rejected(make_producer, probe):
    script = DeliveryScript(
        [
            Timeout(),
            Reject(broker_error("MSG_SIZE_TOO_LARGE")),
            Deliver(),
        ]
    )
    producer = make_producer(
        delivery_timeout_seconds=1.0,
        script=script,
    )
    first = producer.publish_minimal(run_id="run-retry-reject")

    assert first.result.status == "rejected"
    assert first.result.attempts == 2
    assert first.result.error_name == "MSG_SIZE_TOO_LARGE"
    assert producer.faults.produce_call_count == 2
    assert producer.status.available is True

    second = producer.publish_minimal(run_id="run-after-reject")
    assert second.result.status == "delivered"
    assert second.result.attempts == 1
    assert producer.faults.produce_call_count == 3

    messages = probe.from_beginning(
        producer.topic_name("runs"),
        expected=1,
    )
    assert len(messages) == 1
    assert messages[0].event() == second.event
    assert any("MSG_SIZE_TOO_LARGE" in error for error in producer.errors)
