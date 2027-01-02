from __future__ import annotations

import copy
import uuid
from datetime import datetime, timedelta, timezone

from .envelope import EVENT_TYPES, EventEnvelope


def user_headers() -> list[tuple[str, bytes]]:
    return [
        ("x-trace-id", f"trace-{uuid.uuid4().hex[:8]}".encode("utf-8")),
        ("x-source", b"game-aggregator-integration"),
        ("x-unicode", "тест".encode("utf-8")),
    ]


class EventFactory:
    def __init__(self, run_id: str | None = None) -> None:
        self.run_id = run_id or f"run-{uuid.uuid4().hex[:12]}"
        self._counter = 0

    def _next(self, prefix: str) -> tuple[str, str, int]:
        self._counter += 1
        index = self._counter
        event_id = f"{prefix}-{uuid.uuid4()}"
        occurred_at = (
            datetime.now(timezone.utc) + timedelta(milliseconds=index)
        ).isoformat(timespec="milliseconds").replace("+00:00", "Z")
        return event_id, occurred_at, index

    def minimal(self, event_type: str = "run") -> EventEnvelope:
        event_id, occurred_at, index = self._next("minimal")
        return EventEnvelope(
            event_id=event_id,
            occurred_at=occurred_at,
            event_type=event_type,
            run_id=self.run_id,
            stage="system",
            level="info",
            status="success",
            message=f"minimal event {index}",
        )

    def full(self, event_type: str = "run") -> EventEnvelope:
        event_id, occurred_at, index = self._next("full")
        return EventEnvelope(
            event_id=event_id,
            occurred_at=occurred_at,
            event_type=event_type,
            run_id=self.run_id,
            stage="enrich",
            level="info",
            status="success",
            message=f"full event {index}",
            research_id=42 + index,
            entity={"game_slug": f"test-game-{index}", "game_title": "Test Game"},
            metrics={"duration_ms": 10 + index},
            data={"source": "integration-test", "sequence": index},
        )

    def typed(self, event_type: str) -> EventEnvelope:
        return self.full(event_type=event_type)

    def special_chars(self) -> EventEnvelope:
        event = self.full(event_type="comment")
        event.message = 'Кириллица, эмодзи 🎮, "кавычки", переносы\nстрок'
        event.entity = {
            "game_title": 'Игра "Тест" 🎮',
            "note": "первая строка\nвторая строка",
        }
        event.data = {
            "nested": {
                "json": '{"ok": true, "quotes": "\\"value\\""}',
                "emoji": "😀",
                "list": [1, "two", None],
            }
        }
        return event

    def batch(self, count: int, event_type: str | None = None) -> list[EventEnvelope]:
        return [
            self.full(event_type=event_type or EVENT_TYPES[index % len(EVENT_TYPES)])
            for index in range(count)
        ]

    def duplicate(self, event: EventEnvelope) -> EventEnvelope:
        return EventEnvelope.from_dict(copy.deepcopy(event.to_dict()))
