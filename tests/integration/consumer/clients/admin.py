from __future__ import annotations

import time

from confluent_kafka import ConsumerGroupTopicPartitions, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic, OffsetSpec

from src.clients.kafka import KafkaConfig


class TopicAdmin:
    def __init__(self, config: KafkaConfig) -> None:
        client_config = config.client_config(
            client_id=f"{config.client_id}-admin"
        )
        client_config["log_level"] = 0
        self._admin = AdminClient(client_config)

    def check_connection(self, timeout: float = 5.0) -> set[str]:
        metadata = self._admin.list_topics(timeout=timeout)
        return set(metadata.topics)

    def create_topic(
        self,
        name: str,
        *,
        partitions: int = 2,
        replication_factor: int = 1,
    ) -> None:
        futures = self._admin.create_topics(
            [
                NewTopic(
                    name,
                    num_partitions=partitions,
                    replication_factor=replication_factor,
                )
            ]
        )
        futures[name].result(timeout=10)

    def delete_topics(self, names: list[str]) -> None:
        if not names:
            return
        try:
            futures = self._admin.delete_topics(list(names))
        except Exception:
            return
        for future in futures.values():
            try:
                future.result(timeout=10)
            except Exception:
                pass

    def delete_group(self, group_id: str) -> None:
        for attempt in range(10):
            try:
                future = self._admin.delete_consumer_groups([group_id])[group_id]
                future.result(timeout=10)
                return
            except Exception:
                if attempt < 9:
                    time.sleep(0.2)

    def _offsets(
        self,
        topic: str,
        partitions: int,
        spec: OffsetSpec,
    ) -> dict[int, int]:
        requests = {
            TopicPartition(topic, partition): spec
            for partition in range(partitions)
        }
        futures = self._admin.list_offsets(requests, request_timeout=10)
        return {
            tp.partition: future.result(timeout=10).offset
            for tp, future in futures.items()
        }

    def end_offsets(self, topic: str, partitions: int = 2) -> dict[int, int]:
        return self._offsets(topic, partitions, OffsetSpec.latest())

    def start_offsets(self, topic: str, partitions: int = 2) -> dict[int, int]:
        return self._offsets(topic, partitions, OffsetSpec.earliest())

    def committed_offsets(
        self,
        group_id: str,
        topic: str,
        partitions: int = 2,
    ) -> dict[int, int]:
        topic_partitions = [
            TopicPartition(topic, partition)
            for partition in range(partitions)
        ]
        try:
            future = self._admin.list_consumer_group_offsets(
                [ConsumerGroupTopicPartitions(group_id, topic_partitions)]
            )[group_id]
            result = future.result(timeout=10)
        except Exception:
            return {}
        return {
            tp.partition: tp.offset
            for tp in result.topic_partitions
            if tp.offset is not None and tp.offset >= 0
        }
