from __future__ import annotations

from ..clients.admin import KafkaAdminClient


class OffsetSteps:
    def __init__(self, admin: KafkaAdminClient) -> None:
        self.admin = admin

    def committed(
        self,
        group: str,
        topic: str,
        partitions: list[int],
    ) -> dict[int, int]:
        return self.admin.committed_offsets(group, topic, partitions)

    def end_offsets(self, topic: str, partitions: list[int]) -> dict[int, int]:
        return self.admin.end_offsets(topic, partitions)

    def earliest_offsets(self, topic: str, partitions: list[int]) -> dict[int, int]:
        return self.admin.earliest_offsets(topic, partitions)

    def lag(
        self,
        group: str,
        topic: str,
        partitions: list[int],
    ) -> dict[int, int]:
        committed = self.committed(group, topic, partitions)
        end = self.end_offsets(topic, partitions)
        result: dict[int, int] = {}
        for partition in partitions:
            position = committed.get(partition, -1)
            if position < 0:
                position = end.get(partition, 0)
            result[partition] = max(0, end.get(partition, 0) - position)
        return result

    def reset(
        self,
        group: str,
        topic: str,
        partitions: list[int],
        target: str,
    ) -> dict[int, int]:
        return self.admin.reset_offsets(group, topic, partitions, target)

    def wait_committed(
        self,
        group: str,
        topic: str,
        partition: int,
        expected: int,
        timeout: float = 10.0,
    ) -> int:
        return self.admin.wait_committed_offset(
            group,
            topic,
            partition,
            expected,
            timeout=timeout,
        )
