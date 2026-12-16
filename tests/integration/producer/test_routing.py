from __future__ import annotations

import pytest
from qase.pytest import qase

from .data.event_catalog import EVENT_GROUPS

pytestmark = [pytest.mark.integration, pytest.mark.kafka, pytest.mark.producer]


def _assert_group_routing(
    make_producer,
    topics,
    probe,
    logical_key: str,
    expected_types: tuple[str, ...],
) -> None:
    producer = make_producer(topics_map=topics.all())
    outcomes = [
        producer.publish_event(
            event_type,
            run_id="run-routing",
            game_slug="routing-game",
            message=f"route {event_type}",
        )
        for event_type in expected_types
    ]
    target_topic = producer.topic_name(logical_key)

    assert len(outcomes) == len(expected_types)
    for outcome in outcomes:
        assert outcome.result.status == "delivered"
        assert outcome.result.attempts == 1
        assert outcome.result.topic == target_topic

    messages = probe.from_beginning(target_topic, expected=len(expected_types))
    assert len(messages) == len(expected_types)
    assert {message.event().event_id for message in messages} == {
        outcome.event.event_id for outcome in outcomes
    }
    assert {message.event().event_type for message in messages} == set(
        expected_types
    )
    assert producer.faults.produce_call_count == len(expected_types)
    assert producer.errors == []


@qase.id(122)
@pytest.mark.p0
def test_t020_runs_events_route_to_runs_topic(make_producer, topics, probe):
    _assert_group_routing(
        make_producer,
        topics,
        probe,
        "runs",
        EVENT_GROUPS["runs"],
    )


@qase.id(123)
@pytest.mark.p0
def test_t021_game_cards_events_route_to_game_cards_topic(
    make_producer,
    topics,
    probe,
):
    _assert_group_routing(
        make_producer,
        topics,
        probe,
        "game_cards",
        EVENT_GROUPS["game_cards"],
    )


@qase.id(124)
@pytest.mark.p0
def test_t022_comments_events_route_to_comments_topic(
    make_producer,
    topics,
    probe,
):
    _assert_group_routing(
        make_producer,
        topics,
        probe,
        "comments",
        EVENT_GROUPS["comments"],
    )


@qase.id(125)
@pytest.mark.p0
def test_t023_analyses_events_route_to_analyses_topic(
    make_producer,
    topics,
    probe,
):
    _assert_group_routing(
        make_producer,
        topics,
        probe,
        "analyses",
        EVENT_GROUPS["analyses"],
    )


@qase.id(126)
@pytest.mark.p0
def test_t024_letsplays_events_route_to_letsplays_topic(
    make_producer,
    topics,
    probe,
):
    _assert_group_routing(
        make_producer,
        topics,
        probe,
        "letsplays",
        EVENT_GROUPS["letsplays"],
    )


@qase.id(127)
@pytest.mark.p0
def test_t025_errors_events_route_to_errors_topic(
    make_producer,
    topics,
    probe,
):
    _assert_group_routing(
        make_producer,
        topics,
        probe,
        "errors",
        EVENT_GROUPS["errors"],
    )
