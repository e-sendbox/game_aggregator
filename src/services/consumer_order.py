from __future__ import annotations

import time
from dataclasses import dataclass
from datetime import datetime
from typing import Any


@dataclass(frozen=True)
class BufferedEvent:
    event: dict[str, Any]
    topic: str
    partition: int
    offset: int
    received_at: float
    sequence: int


@dataclass(frozen=True)
class ReadyEvent:
    event: dict[str, Any]
    topic: str
    partition: int
    offset: int


def process_key(event: dict[str, Any]) -> str:
    run_id = str(event.get("run_id") or "").strip()
    if run_id and run_id != "run-unknown":
        return f"run:{run_id}"
    entity = event.get("entity")
    if isinstance(entity, dict):
        for field in ("game_slug", "game_id", "game_title"):
            value = entity.get(field)
            if value:
                return f"key:{value}"
    for field in ("game_slug", "game_id", "game_title"):
        value = event.get(field)
        if value:
            return f"key:{value}"
    return "key:system"


def stage_key(event: dict[str, Any]) -> str:
    return str(event.get("stage") or "system")


def _occurred_at_ts(event: dict[str, Any]) -> float | None:
    raw = event.get("occurred_at")
    if not isinstance(raw, str) or not raw:
        return None
    try:
        return datetime.fromisoformat(raw.replace("Z", "+00:00")).timestamp()
    except ValueError:
        return None


class OrderedEventBuffer:
    def __init__(self, window_seconds: float = 0.3) -> None:
        self.window_seconds = max(0.0, float(window_seconds))
        self._pending: list[BufferedEvent] = []
        self._sequence = 0

    def add(
        self,
        event: dict[str, Any],
        *,
        topic: str,
        partition: int,
        offset: int,
        received_at: float | None = None,
    ) -> None:
        self._pending.append(
            BufferedEvent(
                event=event,
                topic=topic,
                partition=partition,
                offset=offset,
                received_at=time.monotonic() if received_at is None else received_at,
                sequence=self._sequence,
            )
        )
        self._sequence += 1

    def pending_count(self) -> int:
        return len(self._pending)

    def release(
        self,
        now: float | None = None,
        *,
        force: bool = False,
    ) -> list[ReadyEvent]:
        if not self._pending:
            return []
        current = time.monotonic() if now is None else now
        ready: list[ReadyEvent] = []

        while self._pending:
            groups = self._group_pending()
            ordered_keys = sorted(
                groups,
                key=lambda key: self._process_order_key(groups[key]),
            )
            emitted = False
            for key in ordered_keys:
                selected = self._select_process_events(
                    groups[key],
                    now=current,
                    force=force,
                )
                if selected:
                    ready.extend(
                        ReadyEvent(
                            event=item.event,
                            topic=item.topic,
                            partition=item.partition,
                            offset=item.offset,
                        )
                        for item in selected
                    )
                    selected_sequences = {item.sequence for item in selected}
                    self._pending = [
                        item
                        for item in self._pending
                        if item.sequence not in selected_sequences
                    ]
                    emitted = True
                if any(
                    process_key(item.event) == key for item in self._pending
                ):
                    break
            if not emitted:
                break
        return ready

    def _group_pending(self) -> dict[str, list[BufferedEvent]]:
        groups: dict[str, list[BufferedEvent]] = {}
        for item in self._pending:
            groups.setdefault(process_key(item.event), []).append(item)
        return groups

    @staticmethod
    def _order_key(item: BufferedEvent) -> tuple[float, int]:
        ts = _occurred_at_ts(item.event)
        return (
            item.received_at if ts is None else ts,
            item.sequence,
        )

    @staticmethod
    def _process_order_key(events: list[BufferedEvent]) -> tuple[float, int]:
        started = [
            item
            for item in events
            if item.event.get("event_type") == "run.started"
        ]
        candidates = started or events
        ordered = sorted(candidates, key=OrderedEventBuffer._order_key)
        first = ordered[0]
        return OrderedEventBuffer._order_key(first)

    def _select_process_events(
        self,
        events: list[BufferedEvent],
        *,
        now: float,
        force: bool,
    ) -> list[BufferedEvent]:
        ordered = sorted(events, key=self._order_key)
        selected: list[BufferedEvent] = []
        selected_sequences: set[int] = set()

        start_events = [
            item
            for item in ordered
            if item.event.get("event_type") == "run.started"
        ]
        for item in start_events:
            selected.append(item)
            selected_sequences.add(item.sequence)

        finish_events = [
            item
            for item in ordered
            if item.event.get("event_type") == "run.finished"
        ]
        stage_events = [
            item
            for item in ordered
            if item.sequence not in selected_sequences
            and item.event.get("event_type") != "run.finished"
        ]

        stages: dict[str, list[BufferedEvent]] = {}
        for item in stage_events:
            stages.setdefault(stage_key(item.event), []).append(item)

        stage_order: list[str] = []
        if stages:
            stage_start_ts: dict[str, tuple[float, int]] = {}
            for stage, items in stages.items():
                started = [
                    item
                    for item in items
                    if item.event.get("event_type") == "stage.started"
                ]
                candidates = started or items
                first = min(candidates, key=self._order_key)
                stage_start_ts[stage] = self._order_key(first)
            stage_order = sorted(stages, key=lambda stage: stage_start_ts[stage])

        for index, stage in enumerate(stage_order):
            items = stages[stage]
            if not items:
                continue
            has_finish = any(
                item.event.get("event_type") == "stage.finished"
                for item in items
            )
            later_pending = any(stages[later] for later in stage_order[index + 1 :])
            age = now - min(item.received_at for item in items)
            expired = (
                force
                or self.window_seconds <= 0.0
                or age >= self.window_seconds
            )
            if later_pending and not has_finish and not expired:
                break
            if not has_finish and not expired:
                break
            selected.extend(self._sort_stage_events(items))

        emitted_sequences = {item.sequence for item in selected}
        remaining_stage_events = [
            item
            for item in stage_events
            if item.sequence not in emitted_sequences
        ]
        if remaining_stage_events:
            return selected

        selected.extend(sorted(finish_events, key=self._order_key))
        return selected

    def _sort_stage_events(self, items: list[BufferedEvent]) -> list[BufferedEvent]:
        def key(item: BufferedEvent) -> tuple[int, float, int]:
            event_type = item.event.get("event_type")
            if event_type == "stage.started":
                rank = 0
            elif event_type == "stage.finished":
                rank = 2
            else:
                rank = 1
            ts = _occurred_at_ts(item.event)
            return (
                rank,
                item.received_at if ts is None else ts,
                item.sequence,
            )

        return sorted(items, key=key)
