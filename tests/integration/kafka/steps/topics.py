from __future__ import annotations

from ..clients.admin import KafkaAdmin
from ..data.topics import TopicSpec


class TopicSteps:
    def __init__(self, admin: KafkaAdmin) -> None:
        self._admin = admin

    def create(self, *, name: str, partitions: int = 2) -> TopicSpec:
        spec = TopicSpec(
            name=name,
            partitions=partitions,
            replication_factor=1,
        )
        self._admin.create_topic(spec)
        return spec

    def delete(self, name: str) -> None:
        self._admin.delete_topics([name])
