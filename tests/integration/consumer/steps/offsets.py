from __future__ import annotations

import time

from ..clients.admin import TopicAdmin


class OffsetSteps:
    def __init__(self, admin: TopicAdmin) -> None:
        self._admin = admin

    def committed_offsets(
        self,
        group_id: str,
        topic: str,
        partitions: int = 2,
    ) -> dict[int, int]:
        return self._admin.committed_offsets(group_id, topic, partitions)

    def end_offsets(self, topic: str, partitions: int = 2) -> dict[int, int]:
        return self._admin.end_offsets(topic, partitions)

    def wait_for_committed(
        self,
        group_id: str,
        topic: str,
        expected: dict[int, int],
        *,
        partitions: int = 2,
        timeout: float = 5.0,
    ) -> dict[int, int]:
        deadline = time.monotonic() + timeout
        committed: dict[int, int] = {}
        while time.monotonic() < deadline:
            committed = self.committed_offsets(group_id, topic, partitions)
            if all(committed.get(p) == value for p, value in expected.items()):
                return committed
            time.sleep(0.05)
        return committed

    def expected_from_records(self, records) -> dict[str, dict[int, int]]:
        expected: dict[str, dict[int, int]] = {}
        for record in records:
            per_topic = expected.setdefault(record.topic, {})
            per_topic[record.partition] = max(
                per_topic.get(record.partition, 0),
                record.offset + 1,
            )
        return expected

    def wait_for_records(
        self,
        group_id: str,
        records,
        *,
        timeout: float = 10.0,
    ) -> bool:
        expected_by_topic = self.expected_from_records(records)
        deadline = time.monotonic() + timeout
        for topic, expected in expected_by_topic.items():
            remaining = max(0.0, deadline - time.monotonic())
            committed = self.wait_for_committed(
                group_id,
                topic,
                expected,
                timeout=remaining,
            )
            if not all(committed.get(p) == value for p, value in expected.items()):
                return False
        return True
