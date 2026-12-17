from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from typing import Any

from src.services.events_service import EventEnvelope, EventsService

from .event_catalog import EVENT_TOPIC_KEY

_BASE_TIME = datetime(2026, 12, 16, 10, 0, 0, tzinfo=timezone.utc)


def occurred_at(seconds: float = 0.0) -> str:
    moment = _BASE_TIME + timedelta(seconds=seconds)
    return moment.isoformat(timespec="milliseconds").replace("+00:00", "Z")


def make_event(
    events: EventsService,
    event_type: str,
    *,
    run_id: str = "run-1",
    stage: str = "system",
    at: float = 0.0,
    message: str = "",
    entity: dict[str, Any] | None = None,
    metrics: dict[str, Any] | None = None,
    data: dict[str, Any] | None = None,
    error: dict[str, Any] | None = None,
    research_id: int | None = None,
) -> EventEnvelope:
    return events.make_event(
        event_type,
        run_id=run_id,
        stage=stage,
        message=message,
        entity=entity,
        metrics=metrics,
        data=data,
        error=error,
        research_id=research_id,
        occurred_at=occurred_at(at),
    )


def minimal_envelope(
    events: EventsService,
    *,
    run_id: str = "run-minimal",
    event_type: str = "run.started",
    at: float = 0.0,
    message: str = "minimal event",
) -> EventEnvelope:
    return make_event(
        events,
        event_type,
        run_id=run_id,
        at=at,
        message=message,
    )


def full_envelope(
    events: EventsService,
    *,
    run_id: str = "run-full",
    at: float = 0.0,
    research_id: int | None = 777,
) -> EventEnvelope:
    return make_event(
        events,
        "run.started",
        run_id=run_id,
        stage="enrich",
        at=at,
        message="full envelope",
        entity={"game_slug": "test-game"},
        metrics={"duration_ms": 12},
        data={"source": "consumer-integration", "step": 1},
        research_id=research_id,
    )


def all_event_types(
    events: EventsService,
    *,
    run_id: str = "run-all-types",
    start_at: float = 0.0,
) -> list[tuple[str, EventEnvelope]]:
    result: list[tuple[str, EventEnvelope]] = []
    index = 0
    for event_type, topic_key in EVENT_TOPIC_KEY.items():
        result.append(
            (
                topic_key,
                make_event(
                    events,
                    event_type,
                    run_id=run_id,
                    stage="system",
                    at=start_at + index * 0.001,
                    message=f"all-types {event_type}",
                    entity={"game_slug": "all-types"},
                ),
            )
        )
        index += 1
    return result


def pipeline_batch(
    events: EventsService,
    *,
    run_id: str = "run-pipeline",
    start_at: float = 0.0,
) -> list[tuple[str, EventEnvelope]]:
    items: list[tuple[str, EventEnvelope]] = []

    def add(
        event_type: str,
        *,
        stage: str = "system",
        at: float,
        message: str = "",
        entity: dict[str, Any] | None = None,
    ) -> None:
        items.append(
            (
                EVENT_TOPIC_KEY[event_type],
                make_event(
                    events,
                    event_type,
                    run_id=run_id,
                    stage=stage,
                    at=start_at + at,
                    message=message,
                    entity=entity,
                ),
            )
        )

    add("run.started", at=0.0, message="start")
    add("stage.started", stage="collect", at=1.0)
    add("stage.finished", stage="collect", at=2.0)
    add("stage.started", stage="enrich", at=3.0)
    add(
        "game.added",
        stage="enrich",
        at=4.0,
        message="game added",
        entity={"game_slug": "pipeline-game"},
    )
    add("stage.finished", stage="enrich", at=5.0)
    add("stage.started", stage="comments", at=6.0)
    add(
        "comments.collected",
        stage="comments",
        at=7.0,
        message="comments",
        entity={"game_slug": "pipeline-game"},
    )
    add("stage.finished", stage="comments", at=8.0)
    add("stage.started", stage="analyze", at=9.0)
    add(
        "analysis.finished",
        stage="analyze",
        at=10.0,
        message="analysis",
        entity={"game_slug": "pipeline-game"},
    )
    add("stage.finished", stage="analyze", at=11.0)
    add("stage.started", stage="letsplay", at=12.0)
    add(
        "letsplay.summary_finished",
        stage="letsplay",
        at=13.0,
        message="letsplay",
        entity={"game_slug": "pipeline-game"},
    )
    add("stage.finished", stage="letsplay", at=14.0)
    add("run.finished", at=15.0, message="finish")
    return items


def barrier_batch(
    events: EventsService,
    *,
    run_id_add: str = "run-add-games",
    run_id_update: str = "run-update-games",
    start_at: float = 0.0,
) -> dict[str, list[tuple[str, EventEnvelope]]]:
    def item(
        event_type: str,
        *,
        run_id: str,
        stage: str = "system",
        at: float,
        message: str = "",
        entity: dict[str, Any] | None = None,
    ) -> tuple[str, EventEnvelope]:
        return (
            EVENT_TOPIC_KEY[event_type],
            make_event(
                events,
                event_type,
                run_id=run_id,
                stage=stage,
                at=start_at + at,
                message=message,
                entity=entity,
            ),
        )

    add_prefix = [
        item("run.started", run_id=run_id_add, at=0.0, message="start add"),
        item("stage.started", run_id=run_id_add, stage="enrich", at=1.0),
        item(
            "game.added",
            run_id=run_id_add,
            stage="enrich",
            at=2.0,
            message="game added",
            entity={"game_slug": "barrier-game"},
        ),
    ]
    add_finish = [
        item("stage.finished", run_id=run_id_add, stage="enrich", at=3.0),
        item("run.finished", run_id=run_id_add, at=4.0, message="finish add"),
    ]
    update_events = [
        item("run.started", run_id=run_id_update, at=1.5, message="start update"),
        item("stage.started", run_id=run_id_update, stage="enrich", at=1.6),
        item(
            "game.updated",
            run_id=run_id_update,
            stage="enrich",
            at=2.0,
            message="game updated",
            entity={"game_slug": "barrier-game"},
        ),
        item("stage.finished", run_id=run_id_update, stage="enrich", at=2.5),
        item("run.finished", run_id=run_id_update, at=3.5, message="finish update"),
    ]
    return {
        "add_prefix": add_prefix,
        "add_finish": add_finish,
        "update_events": update_events,
    }


def cross_topic_batch(
    events: EventsService,
    *,
    run_id: str = "run-cross",
    start_at: float = 0.0,
) -> list[tuple[str, EventEnvelope]]:
    items: list[tuple[str, EventEnvelope]] = []

    def add(
        event_type: str,
        *,
        stage: str = "system",
        at: float,
        message: str = "",
        game_slug: str = "cross-game",
    ) -> None:
        items.append(
            (
                EVENT_TOPIC_KEY[event_type],
                make_event(
                    events,
                    event_type,
                    run_id=run_id,
                    stage=stage,
                    at=start_at + at,
                    message=message,
                    entity={"game_slug": game_slug},
                ),
            )
        )

    add("run.started", at=0.0, message="start")
    add("stage.started", stage="enrich", at=1.0)
    add(
        "game.added",
        stage="enrich",
        at=2.0,
        message="game added",
    )
    add("stage.finished", stage="enrich", at=3.0)
    add("stage.started", stage="comments", at=4.0)
    add(
        "comments.collected",
        stage="comments",
        at=5.0,
        message="comments collected",
    )
    add("stage.finished", stage="comments", at=6.0)
    add("run.finished", at=7.0, message="finish")
    return items


def shuffled_stage_events(
    events: EventsService,
    *,
    run_id: str = "run-shuffled",
    start_at: float = 0.0,
) -> list[tuple[str, EventEnvelope]]:
    specs = [
        ("game.added", 4.0, "game added"),
        ("game.updated", 1.0, "game updated early"),
        ("game.added", 5.0, "game added late"),
        ("game.updated", 2.0, "game updated second"),
        ("game.added", 3.0, "game added middle"),
    ]
    result: list[tuple[str, EventEnvelope]] = []
    for event_type, at, message in specs:
        result.append(
            (
                EVENT_TOPIC_KEY[event_type],
                make_event(
                    events,
                    event_type,
                    run_id=run_id,
                    stage="enrich",
                    at=start_at + at,
                    message=message,
                    entity={"game_slug": "shuffled-game"},
                ),
            )
        )
    return result


def shuffled_stage_with_neighbor_events(
    events: EventsService,
    *,
    run_id: str = "run-shuffled",
    start_at: float = 0.0,
) -> list[tuple[str, EventEnvelope]]:
    items: list[tuple[str, EventEnvelope]] = []

    def add(
        event_type: str,
        *,
        stage: str = "system",
        at: float,
        message: str = "",
        entity: dict[str, Any] | None = None,
    ) -> None:
        items.append(
            (
                EVENT_TOPIC_KEY[event_type],
                make_event(
                    events,
                    event_type,
                    run_id=run_id,
                    stage=stage,
                    at=start_at + at,
                    message=message,
                    entity=entity or {"game_slug": "shuffled-game"},
                ),
            )
        )

    add("stage.started", stage="enrich", at=0.5)
    shuffled_specs = [
        ("game.added", 4.0, "game added"),
        ("game.updated", 1.0, "game updated early"),
        ("game.added", 5.0, "game added late"),
        ("game.updated", 2.0, "game updated second"),
        ("game.added", 3.0, "game added middle"),
    ]
    for event_type, at, message in shuffled_specs:
        add(
            event_type,
            stage="enrich",
            at=at,
            message=message,
        )
    add("stage.started", stage="comments", at=6.0)
    add(
        "comments.collected",
        stage="comments",
        at=7.0,
        message="comments collected",
    )
    add("stage.finished", stage="comments", at=8.0)
    add("stage.finished", stage="enrich", at=5.5)
    return items


def corrupt_payloads() -> list[bytes]:
    return [
        b"{not-json",
        b"",
        json.dumps(
            {
                "event_id": "incomplete",
                "event_type": "run.started",
            }
        ).encode("utf-8"),
        json.dumps(
            {
                "event_id": "bad-types",
                "occurred_at": occurred_at(0.0),
                "entity": "not-a-dict",
            }
        ).encode("utf-8"),
    ]


def large_batch(
    events: EventsService,
    *,
    count: int = 600,
    run_id: str = "run-large",
    start_at: float = 0.0,
) -> list[EventEnvelope]:
    return [
        make_event(
            events,
            "run.started",
            run_id=run_id,
            stage="system",
            at=start_at + index * 0.001,
            message=f"large {index}",
        )
        for index in range(count)
    ]


def restart_batch(
    events: EventsService,
    *,
    run_id: str = "run-restart",
    count: int = 3,
    start_at: float = 0.0,
    message_prefix: str = "restart",
) -> list[EventEnvelope]:
    return [
        make_event(
            events,
            "run.started",
            run_id=run_id,
            stage="system",
            at=start_at + index * 0.001,
            message=f"{message_prefix} {index}",
        )
        for index in range(count)
    ]
