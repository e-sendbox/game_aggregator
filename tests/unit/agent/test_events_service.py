from __future__ import annotations

import pytest

from src.services.events_service import ALL_EVENT_TYPES, EventsService


def test_make_event_contains_envelope_fields_and_round_trips():
    service = EventsService()
    event = service.make_event(
        "game.added",
        run_id="run-1",
        stage="enrich",
        message="добавлена игра",
        research_id=42,
        entity={"game_slug": "elden-ring", "game_title": "Elden Ring"},
        metrics={"duration_ms": 12},
        data={"platforms": ["PC"]},
    )
    payload = event.to_dict()
    assert payload["schema_version"] == 1
    assert payload["producer"] == "metacritic-research"
    assert payload["event_id"]
    assert payload["occurred_at"].endswith("Z")
    assert payload["run_id"] == "run-1"
    assert payload["research_id"] == 42
    assert payload["event_type"] == "game.added"

    restored = service.parse(event.to_bytes())
    assert restored.to_dict() == payload


def test_research_id_is_omitted_when_absent():
    service = EventsService()
    payload = service.make_event("run.started", run_id="run-2").to_dict()
    assert "research_id" not in payload


def test_topic_routing_and_keys_cover_catalog_families():
    service = EventsService()
    cases = {
        "run.started": "telemetry.runs",
        "stage.progress": "telemetry.runs",
        "game.updated": "telemetry.game_cards",
        "comments.collected": "telemetry.comments",
        "analysis.finished": "telemetry.analyses",
        "letsplay.summary_finished": "telemetry.letsplays",
        "error": "telemetry.errors",
        "platform.not_found": "telemetry.errors",
    }
    for event_type, expected_topic in cases.items():
        assert event_type in ALL_EVENT_TYPES
        assert service.topic_for(event_type) == expected_topic

    game_event = service.make_event(
        "game.added",
        run_id="run-3",
        entity={"game_slug": "hades"},
    )
    assert service.key_for(game_event) == "hades"
    run_event = service.make_event("run.started", run_id="run-3")
    assert service.key_for(run_event) == "run-3"


def test_unknown_event_type_rejected_and_line_format():
    service = EventsService()
    with pytest.raises(ValueError):
        service.make_event("unknown.event", run_id="run-4")
    line = service.format_line(
        {
            "occurred_at": "2026-12-15T12:34:56.000Z",
            "message": "привет",
        }
    )
    assert line == "12:34:56 привет"
