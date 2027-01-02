from __future__ import annotations

import uuid
from typing import Any

from src.services.events_service import EventEnvelope, EventsService


def new_run_id() -> str:
    return f"run-{uuid.uuid4().hex[:12]}"


class EventDatasetFactory:
    def __init__(self, events: EventsService) -> None:
        self._events = events

    def minimal(
        self,
        *,
        run_id: str | None = None,
        event_type: str = "run.started",
        message: str = "minimal event",
        entity: dict[str, Any] | None = None,
    ) -> EventEnvelope:
        return self._events.make_event(
            event_type,
            run_id=run_id or new_run_id(),
            message=message,
            entity=dict(entity or {}),
        )

    def full(
        self,
        *,
        run_id: str | None = None,
        event_type: str = "run.started",
        message: str = "full event",
        entity: dict[str, Any] | None = None,
        metrics: dict[str, Any] | None = None,
        data: dict[str, Any] | None = None,
        error: dict[str, Any] | None = None,
        research_id: int | None = 42,
    ) -> EventEnvelope:
        return self._events.make_event(
            event_type,
            run_id=run_id or new_run_id(),
            stage="enrich",
            level="info",
            status="success",
            message=message,
            research_id=research_id,
            entity=dict(entity or {"game_slug": "test-game"}),
            metrics=dict(metrics or {"duration_ms": 12}),
            error=error,
            data=dict(data or {"source": "producer-integration", "step": 1}),
        )

    def typed(
        self,
        event_type: str,
        *,
        run_id: str | None = None,
        game_slug: str = "test-game",
        research_id: int | None = None,
        message: str = "typed event",
        entity: dict[str, Any] | None = None,
        data: dict[str, Any] | None = None,
        error: dict[str, Any] | None = None,
    ) -> EventEnvelope:
        payload_entity = {"game_slug": game_slug}
        if entity:
            payload_entity.update(entity)
        return self._events.make_event(
            event_type,
            run_id=run_id or new_run_id(),
            message=message,
            research_id=research_id,
            entity=payload_entity,
            data=dict(data or {}),
            error=error,
        )

    def special_chars(
        self,
        *,
        run_id: str | None = None,
        event_type: str = "comments.collected",
        message: str = 'Кириллица, эмодзи 🎮, "кавычки", переносы\nстрок',
    ) -> EventEnvelope:
        return self._events.make_event(
            event_type,
            run_id=run_id or new_run_id(),
            message=message,
            entity={
                "game_slug": "special-game",
                "game_title": 'Игра "Тест" 🎮',
                "note": "первая строка\nвторая строка",
            },
            data={
                "nested": {
                    "json": '{"ok": true, "quotes": "\\"value\\""}',
                    "emoji": "😀",
                    "list": [1, "two", None],
                }
            },
        )

    def nested_boundary(
        self,
        *,
        run_id: str | None = None,
        event_type: str = "game.updated",
    ) -> EventEnvelope:
        return self._events.make_event(
            event_type,
            run_id=run_id or new_run_id(),
            message="boundary values",
            entity={"game_slug": "boundary-game", "empty": {}, "items": []},
            metrics={"zero": 0, "negative": -1, "large": 10**9},
            data={
                "null_value": None,
                "empty_object": {},
                "empty_list": [],
                "booleans": [True, False],
                "numbers": [0, 1, -1, 3.14],
                "large_text": "x" * 4096,
                "nested": {"level": {"values": ["one", "два", None]}},
            },
        )

    def invalid_serialization(
        self,
        *,
        run_id: str | None = None,
    ) -> EventEnvelope:
        event = self.minimal(run_id=run_id, event_type="run.started")
        event.data = {"bad": {1, 2}}
        return event
