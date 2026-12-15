from __future__ import annotations

from confluent_kafka import ConsumerGroupTopicPartitions, KafkaException, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic, OffsetSpec

from ..data.topics import TopicSpec
from .config import BrokerSettings, admin_config
from .errors import KafkaOperationError, error_name, operation_error


class KafkaAdmin:
    def __init__(self, settings: BrokerSettings) -> None:
        self._settings = settings
        self._admin = AdminClient(
            admin_config(settings.credentials.admin, settings)
        )

    def check_connection(self, timeout: float = 5.0) -> set[str]:
        try:
            metadata = self._admin.list_topics(timeout=timeout)
        except KafkaException as exc:
            raise operation_error(exc) from exc
        return set(metadata.topics)

    def create_topic(self, spec: TopicSpec) -> None:
        futures = self._admin.create_topics(
            [
                NewTopic(
                    spec.name,
                    num_partitions=spec.partitions,
                    replication_factor=spec.replication_factor,
                )
            ]
        )
        try:
            futures[spec.name].result(timeout=10)
        except KafkaException as exc:
            raise operation_error(exc) from exc

    def delete_topics(self, names: list[str]) -> None:
        if not names:
            return
        try:
            futures = self._admin.delete_topics(list(names))
        except KafkaException:
            return
        for future in futures.values():
            try:
                future.result(timeout=10)
            except Exception:
                pass

    def delete_group(self, group_id: str) -> None:
        try:
            future = self._admin.delete_consumer_groups([group_id])[group_id]
            future.result(timeout=10)
        except Exception:
            pass

    def delete_groups(self, group_ids: list[str]) -> None:
        for group_id in group_ids:
            self.delete_group(group_id)

    def _offsets(self, topic: str, partitions: int, spec: OffsetSpec) -> dict[int, int]:
        requests = {
            TopicPartition(topic, partition): spec
            for partition in range(partitions)
        }
        try:
            futures = self._admin.list_offsets(requests, request_timeout=10)
            return {
                tp.partition: future.result(timeout=10).offset
                for tp, future in futures.items()
            }
        except KafkaException as exc:
            raise operation_error(exc) from exc

    def end_offsets(self, topic: str, partitions: int = 2) -> dict[int, int]:
        return self._offsets(topic, partitions, OffsetSpec.latest())

    def start_offsets(self, topic: str, partitions: int = 2) -> dict[int, int]:
        return self._offsets(topic, partitions, OffsetSpec.earliest())

    def committed_offsets(
        self, group_id: str, topic: str, partitions: int = 2
    ) -> dict[int, int]:
        topic_partitions = [
            TopicPartition(topic, partition) for partition in range(partitions)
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

    def set_group_offsets(
        self, group_id: str, topic: str, offsets: dict[int, int]
    ) -> None:
        topic_partitions = [
            TopicPartition(topic, partition, offset)
            for partition, offset in sorted(offsets.items())
        ]
        try:
            future = self._admin.alter_consumer_group_offsets(
                [ConsumerGroupTopicPartitions(group_id, topic_partitions)]
            )[group_id]
            future.result(timeout=10)
        except KafkaException as exc:
            raise KafkaOperationError(error_name(exc), str(exc)) from exc
