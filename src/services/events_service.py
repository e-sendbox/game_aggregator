from __future__ import annotations

import json
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

from src.clients.kafka import DEFAULT_TOPICS

RUN_EVENTS = {
    "run.started",
    "run.finished",
    "run.failed",
    "run.requested",
    "run.reset",
    "run.skipped",
    "run.scheduled",
    "stage.started",
    "stage.finished",
    "stage.progress",
}

GAME_EVENTS = {
    "game.discovered",
    "game.added",
    "game.updated",
    "game.failed",
}

COMMENT_EVENTS = {
    "comments.collection_started",
    "comments.collected",
    "comments.collection_failed",
    "comments.collection_finished",
}

ANALYSIS_EVENTS = {
    "analysis.started",
    "analysis.finished",
    "analysis.run_finished",
}

LETSPLAY_EVENTS = {
    "letsplay.search_finished",
    "letsplay.summary_finished",
}

ERROR_EVENTS = {
    "error",
    "consumer.error",
    "platform.not_found",
}

ALL_EVENT_TYPES = (
    RUN_EVENTS
    | GAME_EVENTS
    | COMMENT_EVENTS
    | ANALYSIS_EVENTS
    | LETSPLAY_EVENTS
    | ERROR_EVENTS
)


def _utc_now() -> str:
    return (
        datetime.now(timezone.utc)
        .isoformat(timespec="milliseconds")
        .replace("+00:00", "Z")
    )


@dataclass
class EventEnvelope:
    event_id: str
    occurred_at: str
    event_type: str = "run.started"
    schema_version: int = 1
    producer: str = "metacritic-research"
    run_id: str = "run-unknown"
    stage: str = "system"
    level: str = "info"
    status: str = "success"
    message: str = ""
    research_id: int | None = None
    entity: dict[str, Any] = field(default_factory=dict)
    metrics: dict[str, Any] = field(default_factory=dict)
    error: dict[str, Any] | None = None
    data: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "schema_version": self.schema_version,
            "event_id": self.event_id,
            "occurred_at": self.occurred_at,
            "producer": self.producer,
            "run_id": self.run_id,
        }
        if self.research_id is not None:
            payload["research_id"] = self.research_id
        payload.update(
            {
                "event_type": self.event_type,
                "stage": self.stage,
                "level": self.level,
                "status": self.status,
                "message": self.message,
                "entity": self.entity,
                "metrics": self.metrics,
                "error": self.error,
                "data": self.data,
            }
        )
        return payload

    def to_bytes(self) -> bytes:
        return json.dumps(self.to_dict(), ensure_ascii=False).encode("utf-8")

    @classmethod
    def from_dict(cls, payload: dict[str, Any]) -> "EventEnvelope":
        return cls(
            event_id=str(payload["event_id"]),
            occurred_at=str(payload["occurred_at"]),
            event_type=str(payload.get("event_type", "run.started")),
            schema_version=int(payload.get("schema_version", 1)),
            producer=str(payload.get("producer", "metacritic-research")),
            run_id=str(payload.get("run_id", "run-unknown")),
            stage=str(payload.get("stage", "system")),
            level=str(payload.get("level", "info")),
            status=str(payload.get("status", "success")),
            message=str(payload.get("message", "")),
            research_id=payload.get("research_id"),
            entity=dict(payload.get("entity") or {}),
            metrics=dict(payload.get("metrics") or {}),
            error=payload.get("error"),
            data=dict(payload.get("data") or {}),
        )

    @classmethod
    def from_bytes(cls, raw: bytes | str) -> "EventEnvelope":
        text = raw.decode("utf-8") if isinstance(raw, (bytes, bytearray)) else raw
        payload = json.loads(text)
        if not isinstance(payload, dict):
            raise ValueError("event envelope must be a JSON object")
        return cls.from_dict(payload)


class EventsService:
    def __init__(self, topics: dict[str, str] | None = None) -> None:
        self.topics = dict(DEFAULT_TOPICS)
        if topics:
            self.topics.update(topics)

    def make_event(
        self,
        event_type: str,
        *,
        run_id: str,
        stage: str = "system",
        level: str = "info",
        status: str = "success",
        message: str = "",
        entity: dict[str, Any] | None = None,
        metrics: dict[str, Any] | None = None,
        error: dict[str, Any] | None = None,
        data: dict[str, Any] | None = None,
        research_id: int | None = None,
        event_id: str | None = None,
        occurred_at: str | None = None,
    ) -> EventEnvelope:
        if event_type not in ALL_EVENT_TYPES:
            raise ValueError(f"unknown event_type: {event_type}")
        return EventEnvelope(
            event_id=event_id or str(uuid.uuid4()),
            occurred_at=occurred_at or _utc_now(),
            event_type=event_type,
            run_id=run_id,
            stage=stage,
            level=level,
            status=status,
            message=message,
            research_id=research_id,
            entity=dict(entity or {}),
            metrics=dict(metrics or {}),
            error=dict(error) if error is not None else None,
            data=dict(data or {}),
        )

    def topic_for(self, event_type: str) -> str:
        if event_type in GAME_EVENTS:
            return self.topics["game_cards"]
        if event_type in COMMENT_EVENTS:
            return self.topics["comments"]
        if event_type in ANALYSIS_EVENTS:
            return self.topics["analyses"]
        if event_type in LETSPLAY_EVENTS:
            return self.topics["letsplays"]
        if event_type in ERROR_EVENTS:
            return self.topics["errors"]
        return self.topics["runs"]

    def key_for(self, event: EventEnvelope) -> str:
        topic = self.topic_for(event.event_type)
        if topic in (self.topics["runs"], self.topics["errors"]):
            return event.run_id
        for key in ("game_slug", "game_id", "game_title"):
            value = event.entity.get(key)
            if value is not None and value != "":
                return str(value)
        return event.run_id

    def parse(self, raw: bytes | str) -> EventEnvelope:
        return EventEnvelope.from_bytes(raw)

    def format_line(self, event: dict[str, Any]) -> str:
        occurred_at = str(event.get("occurred_at", ""))
        time_part = occurred_at[11:19] if len(occurred_at) >= 19 else occurred_at
        message = str(event.get("message") or event.get("event_type") or "").strip()
        return f"{time_part} {message}".strip()
