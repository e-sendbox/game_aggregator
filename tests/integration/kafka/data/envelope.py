from __future__ import annotations

import json
from dataclasses import dataclass, field
from typing import Any

EVENT_TYPES = ("run", "game_card", "comment", "analysis", "letsplay", "error")


@dataclass
class EventEnvelope:
    event_id: str
    occurred_at: str
    event_type: str = "run"
    schema_version: int = 1
    producer: str = "metacritic-research"
    run_id: str = "run-test"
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
            event_type=str(payload.get("event_type", "run")),
            schema_version=int(payload.get("schema_version", 1)),
            producer=str(payload.get("producer", "metacritic-research")),
            run_id=str(payload.get("run_id", "run-test")),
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
    def from_bytes(cls, raw: bytes) -> "EventEnvelope":
        payload = json.loads(raw.decode("utf-8"))
        if not isinstance(payload, dict):
            raise ValueError("event envelope must be a JSON object")
        return cls.from_dict(payload)
