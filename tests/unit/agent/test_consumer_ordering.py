from __future__ import annotations

from src.services.consumer_order import OrderedEventBuffer, process_key


def event(
    event_type: str,
    *,
    run_id: str = "run-1",
    stage: str = "system",
    occurred_at: str = "2026-12-16T10:00:00.000Z",
    message: str = "",
    entity: dict | None = None,
) -> dict:
    return {
        "schema_version": 1,
        "event_id": f"{event_type}-{run_id}-{occurred_at}-{message}",
        "occurred_at": occurred_at,
        "producer": "metacritic-research",
        "run_id": run_id,
        "event_type": event_type,
        "stage": stage,
        "level": "info",
        "status": "success",
        "message": message,
        "entity": entity or {},
        "metrics": {},
        "error": None,
        "data": {},
    }


def add(buffer: OrderedEventBuffer, payload: dict, offset: int, *, received_at: float = 0.0):
    buffer.add(
        payload,
        topic="telemetry.runs",
        partition=0,
        offset=offset,
        received_at=received_at,
    )


def test_process_key_uses_run_id_and_falls_back_to_game_key():
    assert process_key(event("run.started", run_id="R1")) == "run:R1"
    assert (
        process_key(
            event(
                "game.updated",
                run_id="run-unknown",
                entity={"game_slug": "hades"},
            )
        )
        == "key:hades"
    )


def test_stage_barrier_holds_next_stage_until_finished():
    buffer = OrderedEventBuffer(window_seconds=10.0)
    add(
        buffer,
        event("run.started", occurred_at="2026-12-16T10:00:00.000Z"),
        0,
        received_at=0.0,
    )
    add(
        buffer,
        event(
            "stage.started",
            stage="enrich",
            occurred_at="2026-12-16T10:00:01.000Z",
        ),
        1,
        received_at=0.0,
    )
    add(
        buffer,
        event(
            "game.added",
            stage="enrich",
            occurred_at="2026-12-16T10:00:02.000Z",
            message="added",
        ),
        2,
        received_at=0.0,
    )
    add(
        buffer,
        event(
            "comments.collected",
            stage="comments",
            occurred_at="2026-12-16T10:00:04.000Z",
            message="collected",
        ),
        3,
        received_at=9.0,
    )
    add(
        buffer,
        event(
            "stage.finished",
            stage="enrich",
            occurred_at="2026-12-16T10:00:03.000Z",
        ),
        4,
        received_at=0.0,
    )

    first = buffer.release(now=10.0)
    assert [item.event["event_type"] for item in first] == [
        "run.started",
        "stage.started",
        "game.added",
        "stage.finished",
    ]
    assert buffer.pending_count() == 1

    second = buffer.release(now=20.0)
    assert [item.event["event_type"] for item in second] == [
        "comments.collected"
    ]


def test_process_waits_for_run_finished_before_next_process():
    buffer = OrderedEventBuffer(window_seconds=10.0)
    add(
        buffer,
        event(
            "run.started",
            run_id="R1",
            occurred_at="2026-12-16T10:00:00.000Z",
        ),
        0,
        received_at=0.0,
    )
    add(
        buffer,
        event(
            "stage.started",
            run_id="R1",
            stage="enrich",
            occurred_at="2026-12-16T10:00:01.000Z",
        ),
        1,
        received_at=0.0,
    )
    add(
        buffer,
        event(
            "stage.finished",
            run_id="R1",
            stage="enrich",
            occurred_at="2026-12-16T10:00:02.000Z",
        ),
        2,
        received_at=0.0,
    )
    add(
        buffer,
        event(
            "run.started",
            run_id="R2",
            occurred_at="2026-12-16T10:00:01.000Z",
        ),
        3,
        received_at=0.0,
    )
    add(
        buffer,
        event(
            "run.finished",
            run_id="R2",
            occurred_at="2026-12-16T10:00:04.000Z",
        ),
        4,
        received_at=0.0,
    )

    first = buffer.release(now=10.0)
    assert [
        (item.event["run_id"], item.event["event_type"]) for item in first
    ] == [
        ("R1", "run.started"),
        ("R1", "stage.started"),
        ("R1", "stage.finished"),
    ]

    add(
        buffer,
        event(
            "run.finished",
            run_id="R1",
            occurred_at="2026-12-16T10:00:03.000Z",
        ),
        5,
        received_at=10.0,
    )
    second = buffer.release(now=10.1)
    assert [
        (item.event["run_id"], item.event["event_type"]) for item in second
    ] == [
        ("R1", "run.finished"),
        ("R2", "run.started"),
        ("R2", "run.finished"),
    ]


def test_next_process_waits_for_previous_run_finish():
    buffer = OrderedEventBuffer(window_seconds=0.0)
    add(
        buffer,
        event("run.started", run_id="R1", occurred_at="2026-12-16T10:00:00.000Z"),
        0,
    )
    add(
        buffer,
        event(
            "run.finished",
            run_id="R1",
            occurred_at="2026-12-16T10:00:03.000Z",
        ),
        1,
    )
    add(
        buffer,
        event("game.updated", run_id="R2", occurred_at="2026-12-16T10:00:02.000Z"),
        2,
    )
    add(
        buffer,
        event("run.finished", run_id="R2", occurred_at="2026-12-16T10:00:04.000Z"),
        3,
    )

    released = buffer.release(now=0.0)
    assert [
        (item.event["run_id"], item.event["event_type"]) for item in released
    ] == [
        ("R1", "run.started"),
        ("R1", "run.finished"),
        ("R2", "game.updated"),
        ("R2", "run.finished"),
    ]


def test_events_within_stage_sorted_by_occurred_at():
    buffer = OrderedEventBuffer(window_seconds=0.0)
    add(
        buffer,
        event(
            "game.added",
            stage="enrich",
            occurred_at="2026-12-16T10:00:02.000Z",
            message="second",
        ),
        0,
    )
    add(
        buffer,
        event(
            "game.updated",
            stage="enrich",
            occurred_at="2026-12-16T10:00:01.000Z",
            message="first",
        ),
        1,
    )
    add(
        buffer,
        event(
            "stage.finished",
            stage="enrich",
            occurred_at="2026-12-16T10:00:03.000Z",
        ),
        2,
    )

    released = buffer.release(now=0.0)
    assert [item.event["message"] for item in released] == ["first", "second", ""]
