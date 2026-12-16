from __future__ import annotations

import pytest
from qase.pytest import qase

pytestmark = [pytest.mark.integration, pytest.mark.kafka, pytest.mark.producer]


@qase.id(130)
@pytest.mark.p1
def test_t009_multiple_event_types_keep_order_in_shared_topic(producer, probe):
    seed = producer.publish_event(
        "run.started",
        run_id="run-order",
        message="seed before order check",
    )
    assert seed.result.status == "delivered"
    assert seed.result.attempts == 1

    outcomes = [
        producer.publish_event(
            event_type,
            run_id="run-order",
            message=f"order {event_type}",
        )
        for event_type in ("run.started", "stage.progress", "run.finished")
    ]

    assert all(
        outcome.result.status == "delivered"
        and outcome.result.attempts == 1
        for outcome in outcomes
    )
    assert producer.faults.produce_call_count == 4

    expected_events = [seed.event, *(outcome.event for outcome in outcomes)]
    messages = probe.from_beginning(
        producer.topic_name("runs"),
        expected=len(expected_events),
    )
    assert len(messages) == len(expected_events)
    assert [message.event().event_id for message in messages] == [
        event.event_id for event in expected_events
    ]
    assert all(
        message.event() == event
        for message, event in zip(messages, expected_events)
    )
    assert producer.errors == []


@qase.id(131)
def test_t010_special_chars_dataset_round_trip(producer, probe):
    outcome = producer.publish_special(run_id="run-payload-special")
    assert outcome.result.status == "delivered"
    assert outcome.result.attempts == 1

    messages = probe.from_beginning(
        producer.topic_name("comments"),
        expected=1,
    )
    assert len(messages) == 1
    assert messages[0].event() == outcome.event
    assert "😀" in messages[0].value.decode("utf-8")
    assert producer.errors == []


@qase.id(132)
def test_t011_nested_structures_dataset_round_trip(producer, probe):
    outcome = producer.publish_nested(run_id="run-payload-nested")
    assert outcome.result.status == "delivered"
    assert outcome.result.attempts == 1

    messages = probe.from_beginning(
        producer.topic_name("game_cards"),
        expected=1,
    )
    assert len(messages) == 1
    delivered = messages[0].event()
    assert delivered == outcome.event
    assert delivered.data["empty_object"] == {}
    assert delivered.data["empty_list"] == []
    assert delivered.data["large_text"] == "x" * 4096
    assert producer.errors == []
