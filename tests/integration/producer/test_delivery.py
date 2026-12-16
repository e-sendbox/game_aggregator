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


@qase.id(103)
@pytest.mark.p0
def test_t001_minimal_envelope_delivered(producer, probe):
    outcome = producer.publish_minimal(run_id="run-minimal", message="minimal")
    result = outcome.result

    assert result.ok is True
    assert result.status == "delivered"
    assert result.attempts == 1
    assert result.topic == producer.topic_name("runs")
    assert result.partition in (0, 1)
    assert result.offset is not None and result.offset >= 0

    payload = outcome.event.to_dict()
    assert payload["schema_version"] == 1
    assert payload["producer"] == "metacritic-research"
    assert "research_id" not in payload

    messages = probe.from_beginning(producer.topic_name("runs"), expected=1)
    assert len(messages) == 1
    message = messages[0]
    assert message.event() == outcome.event
    assert message.topic == producer.topic_name("runs")
    assert message.key == outcome.event.run_id.encode("utf-8")
    assert message.partition == result.partition
    assert message.offset == result.offset
    assert producer.errors == []


@qase.id(104)
@pytest.mark.p0
def test_t002_full_envelope_delivered(producer, probe):
    outcome = producer.publish_full(
        run_id="run-full",
        research_id=777,
        message="full envelope",
    )
    result = outcome.result

    assert result.ok is True
    assert result.status == "delivered"
    assert result.attempts == 1
    assert result.topic == producer.topic_name("runs")
    assert result.partition in (0, 1)
    assert result.offset is not None and result.offset >= 0

    payload = outcome.event.to_dict()
    assert payload["research_id"] == 777
    assert payload["entity"]["game_slug"] == "test-game"
    assert payload["metrics"]["duration_ms"] == 12
    assert payload["data"]["source"] == "producer-integration"

    messages = probe.from_beginning(producer.topic_name("runs"), expected=1)
    assert len(messages) == 1
    assert messages[0].event() == outcome.event
    assert messages[0].partition == result.partition
    assert messages[0].offset == result.offset
    assert messages[0].key == b"run-full"
    assert producer.errors == []


@qase.id(105)
@pytest.mark.p0
def test_t003_valid_sasl_admin_credentials_deliver(producer, probe):
    assert producer.config.security_enabled is True
    assert producer.config.mechanism == "SCRAM-SHA-256"
    assert producer.config.username
    assert producer.config.password

    outcome = producer.publish_minimal(run_id="run-sasl", message="sasl ok")
    result = outcome.result

    assert result.ok is True
    assert result.status == "delivered"
    assert result.attempts == 1

    messages = probe.from_beginning(producer.topic_name("runs"), expected=1)
    assert len(messages) == 1
    assert messages[0].event() == outcome.event


@qase.id(106)
@pytest.mark.p1
def test_t004_duplicate_event_id_creates_second_record(producer, probe):
    event = producer.build_full(run_id="run-duplicate", message="duplicate")
    first = producer.publish_envelope(event)
    second = producer.publish_envelope(event)

    assert first.ok is True and first.status == "delivered"
    assert second.ok is True and second.status == "delivered"
    assert (first.partition, first.offset) != (second.partition, second.offset)

    messages = probe.from_beginning(producer.topic_name("runs"), expected=2)
    assert len(messages) == 2
    assert all(message.event() == event for message in messages)
    assert len({(message.partition, message.offset) for message in messages}) == 2
    assert producer.errors == []


@qase.id(107)
@pytest.mark.p0
def test_t005_next_event_waits_for_first_result(make_producer, topics, probe):
    mapping = topics.default_mapping()

    def publish_in_thread(producer, event, results, name) -> None:
        results[name] = producer.publish_envelope(event)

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
        topics_map=mapping,
        delivery_timeout_seconds=1.0,
        script=script,
    )
    first_event = producer.build_minimal(
        run_id="run-sequence",
        message="first",
    )
    second_event = producer.build_minimal(
        run_id="run-sequence",
        message="second",
    )
    results: dict[str, object] = {}
    first_thread = threading.Thread(
        target=publish_in_thread,
        args=(producer, first_event, results, "first"),
    )
    first_thread.start()
    assert started.wait(3.0)
    second_thread = threading.Thread(
        target=publish_in_thread,
        args=(producer, second_event, results, "second"),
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
    assert results["first"].status == "delivered"
    assert results["first"].attempts == 2
    assert results["second"].status == "delivered"
    assert results["second"].attempts == 1
    assert producer.faults.produce_call_count == 3
    delivered_events = [first_event, second_event]

    reject_started = threading.Event()
    reject_release = threading.Event()
    reject_script = DeliveryScript(
        [
            Reject(
                broker_error("MSG_SIZE_TOO_LARGE"),
                gate=reject_release,
                started=reject_started,
            ),
            Deliver(),
        ]
    )
    reject_producer = make_producer(
        topics_map=mapping,
        delivery_timeout_seconds=1.0,
        script=reject_script,
    )
    rejected_first = reject_producer.build_minimal(
        run_id="run-sequence",
        message="rejected first",
    )
    accepted_after_reject = reject_producer.build_minimal(
        run_id="run-sequence",
        message="accepted second",
    )
    reject_results: dict[str, object] = {}
    rejected_thread = threading.Thread(
        target=publish_in_thread,
        args=(reject_producer, rejected_first, reject_results, "first"),
    )
    rejected_thread.start()
    assert reject_started.wait(3.0)
    accepted_thread = threading.Thread(
        target=publish_in_thread,
        args=(
            reject_producer,
            accepted_after_reject,
            reject_results,
            "second",
        ),
    )
    accepted_thread.start()
    time.sleep(0.05)
    try:
        assert reject_producer.faults.produce_call_count == 1
        assert accepted_thread.is_alive()
    finally:
        reject_release.set()
    rejected_thread.join(3.0)
    accepted_thread.join(3.0)

    assert not rejected_thread.is_alive()
    assert not accepted_thread.is_alive()
    assert reject_results["first"].status == "rejected"
    assert reject_results["first"].attempts == 1
    assert reject_results["second"].status == "delivered"
    assert reject_results["second"].attempts == 1
    assert reject_producer.faults.produce_call_count == 2
    delivered_events.append(accepted_after_reject)

    invalid_producer = make_producer(topics_map=mapping)
    invalid_first = invalid_producer.publish_unknown_event_type(
        "unknown.event",
        run_id="run-invalid-sequence",
    )
    assert invalid_first.status == "invalid"
    assert invalid_first.attempts == 0
    assert invalid_producer.faults.produce_call_count == 0
    accepted_after_invalid = invalid_producer.publish_minimal(
        run_id="run-sequence",
        message="accepted after invalid",
    )
    assert accepted_after_invalid.result.status == "delivered"
    assert accepted_after_invalid.result.attempts == 1
    assert invalid_producer.faults.produce_call_count == 1
    delivered_events.append(accepted_after_invalid.event)

    unavailable_producer = make_producer(
        topics_map=mapping,
        delivery_timeout_seconds=0.05,
        health_check_interval_seconds=60.0,
        script=DeliveryScript([Timeout(), Timeout(), Timeout()]),
    )
    failed_first = unavailable_producer.publish_minimal(
        run_id="run-unavailable-sequence",
        message="unavailable first",
    )
    assert failed_first.result.status == "unavailable"
    assert failed_first.result.attempts == 3
    assert unavailable_producer.status.available is False
    assert unavailable_producer.faults.produce_call_count == 3
    skipped_second = unavailable_producer.publish_minimal(
        run_id="run-unavailable-sequence-2",
        message="skipped second",
    )
    assert skipped_second.result.status == "unavailable"
    assert skipped_second.result.attempts == 0
    assert unavailable_producer.faults.produce_call_count == 3
    assert unavailable_producer.faults.check_call_count == 0

    messages = probe.from_beginning(
        producer.topic_name("runs"),
        expected=len(delivered_events),
    )
    assert len(messages) == len(delivered_events)
    assert [message.event().event_id for message in messages] == [
        event.event_id for event in delivered_events
    ]
    assert all(
        message.event() == event
        for message, event in zip(messages, delivered_events)
    )
    assert producer.errors == []
    assert reject_producer.errors
    assert invalid_producer.errors
    assert unavailable_producer.errors


@qase.id(108)
@pytest.mark.p1
def test_t007_special_chars_and_nested_json_round_trip(producer, probe):
    outcome = producer.publish_special(run_id="run-special")
    result = outcome.result

    assert result.status == "delivered"
    assert result.attempts == 1

    messages = probe.from_beginning(producer.topic_name("comments"), expected=1)
    assert len(messages) == 1
    message = messages[0]
    assert message.event() == outcome.event
    raw = message.value.decode("utf-8")
    assert "😀" in raw
    assert "Кириллица" in raw
    assert outcome.event.data["nested"]["json"] == (
        '{"ok": true, "quotes": "\\"value\\""}'
    )
    assert producer.errors == []


@qase.id(109)
@pytest.mark.p1
def test_t008_nested_structures_and_boundary_values_round_trip(producer, probe):
    outcome = producer.publish_nested(run_id="run-boundary")
    result = outcome.result

    assert result.status == "delivered"
    assert result.attempts == 1

    messages = probe.from_beginning(producer.topic_name("game_cards"), expected=1)
    assert len(messages) == 1
    delivered = messages[0].event()
    assert delivered == outcome.event
    assert delivered.data["null_value"] is None
    assert delivered.data["empty_object"] == {}
    assert delivered.data["empty_list"] == []
    assert delivered.data["booleans"] == [True, False]
    assert delivered.data["large_text"] == "x" * 4096
    assert delivered.entity["game_slug"] == "boundary-game"
    assert producer.errors == []
