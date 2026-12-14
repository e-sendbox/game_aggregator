from __future__ import annotations

from ..clients.admin import KafkaAdminClient
from ..data.topics import TopicSpec, topic_name


class TopicSteps:
    def __init__(self, admin: KafkaAdminClient, run_id: str) -> None:
        self.admin = admin
        self.run_id = run_id

    def create(self, slug: str, partitions: int = 2) -> TopicSpec:
        spec = TopicSpec(name=topic_name(self.run_id, slug), partitions=partitions)
        self.admin.create_topic(spec)
        return spec

    def delete(self, spec: TopicSpec) -> None:
        self.admin.delete_topic(spec.name)

    def partition_ids(self, spec: TopicSpec) -> list[int]:
        return spec.partition_ids

    def end_offsets(self, spec: TopicSpec) -> dict[int, int]:
        return self.admin.end_offsets(spec.name, spec.partition_ids)

    def earliest_offsets(self, spec: TopicSpec) -> dict[int, int]:
        return self.admin.earliest_offsets(spec.name, spec.partition_ids)
