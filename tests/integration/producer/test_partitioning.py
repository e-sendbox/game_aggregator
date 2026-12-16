from __future__ import annotations

import pytest
from qase.pytest import qase

pytestmark = [pytest.mark.integration, pytest.mark.kafka, pytest.mark.producer]


@qase.id(128)
@pytest.mark.p0
def test_t026_runs_and_errors_use_run_id_key(producer, probe):
    outcomes = [
        producer.publish_event(
            "run.started",
            run_id="run-key",
            entity={"game_slug": "ignored-slug"},
            message="run",
        ),
        producer.publish_event(
            "stage.started",
            run_id="run-key",
            entity={"game_slug": "ignored-slug"},
            message="stage",
        ),
        producer.publish_event(
            "error",
            run_id="run-key",
            entity={"game_slug": "ignored-slug"},
            error={"code": "E_TEST", "message": "error"},
            message="error",
        ),
    ]

    assert all(
        outcome.result.status == "delivered"
        and outcome.result.attempts == 1
        for outcome in outcomes
    )
    assert all(
        call.key == b"run-key"
        for call in producer.faults.produce_calls
    )

    messages = probe.from_beginning(
        producer.topic_name("runs"),
        expected=3,
    )
    assert len(messages) == 3
    assert all(message.key == b"run-key" for message in messages)
    assert len({message.partition for message in messages}) == 1
    assert {message.event().event_id for message in messages} == {
        outcome.event.event_id for outcome in outcomes
    }
    assert producer.errors == []


@qase.id(129)
@pytest.mark.p0
def test_t027_domain_events_use_game_slug_key(producer, probe):
    outcomes = [
        producer.publish_event(
            event_type,
            run_id=f"run-domain-{index}",
            game_slug="hades",
            message=event_type,
        )
        for index, event_type in enumerate(
            (
                "game.added",
                "comments.collected",
                "analysis.finished",
                "letsplay.summary_finished",
            )
        )
    ]

    assert all(
        outcome.result.status == "delivered"
        and outcome.result.attempts == 1
        for outcome in outcomes
    )
    assert all(
        call.key == b"hades"
        for call in producer.faults.produce_calls
    )

    messages = probe.from_beginning(
        producer.topic_name("game_cards"),
        expected=4,
    )
    assert len(messages) == 4
    assert all(message.key == b"hades" for message in messages)
    assert len({message.partition for message in messages}) == 1
    assert {message.event().event_id for message in messages} == {
        outcome.event.event_id for outcome in outcomes
    }
    assert producer.errors == []
