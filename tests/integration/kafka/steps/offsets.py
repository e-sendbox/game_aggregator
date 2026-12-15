from __future__ import annotations

from ..clients.admin import KafkaAdmin


class OffsetSteps:
    def __init__(self, admin: KafkaAdmin) -> None:
        self._admin = admin

    def end_offsets(self, topic: str, partitions: int = 2) -> dict[int, int]:
        return self._admin.end_offsets(topic, partitions)

    def committed_offsets(
        self, group_id: str, topic: str, partitions: int = 2
    ) -> dict[int, int]:
        return self._admin.committed_offsets(group_id, topic, partitions)

    def lag(self, topic: str, group_id: str, partitions: int = 2) -> dict[int, int]:
        end = self.end_offsets(topic, partitions)
        committed = self.committed_offsets(group_id, topic, partitions)
        return {
            partition: end_value - committed.get(partition, 0)
            for partition, end_value in end.items()
        }

    def reset(
        self,
        topic: str,
        group_id: str,
        policy: str,
        partitions: int = 2,
    ) -> dict[int, int]:
        if policy == "earliest":
            targets = self._admin.start_offsets(topic, partitions)
        elif policy == "latest":
            targets = self._admin.end_offsets(topic, partitions)
        else:
            raise ValueError(f"unsupported reset policy: {policy}")
        self._admin.set_group_offsets(group_id, topic, targets)
        return targets
