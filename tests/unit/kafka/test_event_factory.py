from __future__ import annotations

from tests.integration.kafka.data.envelope import EventEnvelope
from tests.integration.kafka.data.factories import EVENT_TYPES, EventFactory


def test_minimal_envelope_has_mandatory_fields_and_no_research_id():
    event = EventFactory("run-1").minimal()
    payload = event.to_dict()

    assert payload["schema_version"] == 1
    assert payload["event_id"]
    assert payload["occurred_at"]
    assert payload["producer"] == "metacritic-research"
    assert payload["run_id"] == "run-1"
    assert payload["event_type"] == "run"
    assert "research_id" not in payload


def test_full_envelope_round_trips_through_json_bytes():
    event = EventFactory("run-2").full()
    restored = EventEnvelope.from_bytes(event.to_bytes())

    assert restored.to_dict() == event.to_dict()
    assert restored.research_id is not None


def test_special_chars_round_trip_in_utf8():
    event = EventFactory("run-3").special_chars()
    restored = EventEnvelope.from_bytes(event.to_bytes())

    assert restored.to_dict() == event.to_dict()
    assert "🎮" in restored.message
    assert restored.data["nested"]["list"][2] is None


def test_typed_events_keep_event_type():
    factory = EventFactory("run-4")
    for event_type in EVENT_TYPES:
        assert factory.typed(event_type).event_type == event_type


def test_duplicate_keeps_same_event_id():
    factory = EventFactory("run-5")
    event = factory.full()
    duplicate = factory.duplicate(event)

    assert duplicate.event_id == event.event_id
    assert duplicate.to_dict() == event.to_dict()
