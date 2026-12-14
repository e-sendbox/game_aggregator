from __future__ import annotations

import time
from concurrent.futures import Future
from typing import Iterable

from confluent_kafka import (
    ConsumerGroupTopicPartitions,
    KafkaException,
    TopicPartition,
)
from confluent_kafka import KafkaError
from confluent_kafka.admin import AdminClient, NewTopic, OffsetSpec

from ..data.topics import TopicSpec
from .errors import (
    KafkaClientError,
    KafkaFailure,
    failure_from_error,
    failure_from_exception,
)


class KafkaAdminClient:
    def __init__(self, config: dict) -> None:
        self._admin = AdminClient(config)

    def _wait_future(
        self,
        future: Future,
        timeout: float,
        *,
        ignore_codes: Iterable[int] = (),
    ):
        try:
            return future.result(timeout=timeout)
        except KafkaException as exc:
            failure = failure_from_exception(exc)
            if failure.code in set(ignore_codes):
                return None
            raise KafkaClientError(failure) from exc

    def create_topic(self, spec: TopicSpec, timeout: float = 10.0) -> None:
        new_topic = NewTopic(
            spec.name,
            num_partitions=spec.partitions,
            replication_factor=spec.replication_factor,
            config=spec.config,
        )
        futures = self._admin.create_topics([new_topic], request_timeout=timeout)
        for future in futures.values():
            self._wait_future(
                future,
                timeout,
                ignore_codes=(KafkaError.TOPIC_ALREADY_EXISTS,),
            )
        self.wait_topic(spec, timeout=timeout)

    def delete_topic(self, name: str, timeout: float = 10.0) -> None:
        if not name.startswith("test."):
            raise ValueError(f"refusing to delete non-test topic: {name}")
        futures = self._admin.delete_topics([name], request_timeout=timeout)
        for future in futures.values():
            self._wait_future(
                future,
                timeout,
                ignore_codes=(KafkaError.UNKNOWN_TOPIC_OR_PART,),
            )

    def list_topics(self, timeout: float = 5.0) -> set[str]:
        metadata = self._admin.list_topics(timeout=timeout)
        return set(metadata.topics)

    def wait_topic(self, spec: TopicSpec, timeout: float = 10.0) -> None:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            metadata = self._admin.list_topics(timeout=min(2.0, timeout))
            topic = metadata.topics.get(spec.name)
            if topic is not None:
                if topic.error is not None:
                    failure = failure_from_error(topic.error)
                    if failure and failure.code == KafkaError.UNKNOWN_TOPIC_OR_PART:
                        time.sleep(0.1)
                        continue
                    if failure:
                        raise KafkaClientError(failure)
                if len(topic.partitions) >= spec.partitions:
                    return
            time.sleep(0.1)
        raise TimeoutError(
            f"topic {spec.name} did not become ready with {spec.partitions} partitions"
        )

    def partition_ids(self, topic: str, timeout: float = 5.0) -> list[int]:
        metadata = self._admin.list_topics(timeout=timeout)
        topic_metadata = metadata.topics.get(topic)
        if topic_metadata is None or topic_metadata.error is not None:
            failure = failure_from_error(topic_metadata.error) if topic_metadata else None
            raise KafkaClientError(
                failure or KafkaFailure(code=None, name="UNKNOWN_TOPIC", text=topic)
            )
        return sorted(topic_metadata.partitions)

    def _list_offsets(
        self,
        topic: str,
        partitions: Iterable[int],
        spec_factory,
        timeout: float = 5.0,
    ) -> dict[int, int]:
        request = {
            TopicPartition(topic, partition): spec_factory()
            for partition in partitions
        }
        futures = self._admin.list_offsets(request, request_timeout=timeout)
        result: dict[int, int] = {}
        for topic_partition, future in futures.items():
            value = self._wait_future(future, timeout)
            if value is None:
                continue
            result[topic_partition.partition] = int(value.offset)
        return result

    def end_offsets(
        self,
        topic: str,
        partitions: Iterable[int],
        timeout: float = 5.0,
    ) -> dict[int, int]:
        return self._list_offsets(topic, partitions, OffsetSpec.latest, timeout)

    def earliest_offsets(
        self,
        topic: str,
        partitions: Iterable[int],
        timeout: float = 5.0,
    ) -> dict[int, int]:
        return self._list_offsets(topic, partitions, OffsetSpec.earliest, timeout)

    def committed_offsets(
        self,
        group: str,
        topic: str,
        partitions: Iterable[int],
        timeout: float = 5.0,
    ) -> dict[int, int]:
        request = [
            ConsumerGroupTopicPartitions(
                group,
                [TopicPartition(topic, partition) for partition in partitions],
            )
        ]
        futures = self._admin.list_consumer_group_offsets(
            request,
            request_timeout=timeout,
        )
        result: dict[int, int] = {}
        for future in futures.values():
            value = self._wait_future(future, timeout)
            if value is None:
                continue
            for topic_partition in value.topic_partitions or []:
                if topic_partition.error is not None:
                    failure = failure_from_error(topic_partition.error)
                    if failure:
                        raise KafkaClientError(failure)
                result[topic_partition.partition] = int(topic_partition.offset)
        return result

    def reset_offsets(
        self,
        group: str,
        topic: str,
        partitions: Iterable[int],
        target: str | dict[int, int],
        timeout: float = 10.0,
    ) -> dict[int, int]:
        partition_list = list(partitions)
        if target == "earliest":
            offsets = {partition: 0 for partition in partition_list}
        elif target == "latest":
            offsets = self.end_offsets(topic, partition_list, timeout=timeout)
        elif isinstance(target, dict):
            offsets = dict(target)
        else:
            raise ValueError(f"unsupported reset target: {target}")

        request = [
            ConsumerGroupTopicPartitions(
                group,
                [
                    TopicPartition(topic, partition, offset)
                    for partition, offset in offsets.items()
                ],
            )
        ]
        futures = self._admin.alter_consumer_group_offsets(
            request,
            request_timeout=timeout,
        )
        for future in futures.values():
            value = self._wait_future(future, timeout)
            if value is None:
                continue
            for topic_partition in value.topic_partitions or []:
                if topic_partition.error is not None:
                    failure = failure_from_error(topic_partition.error)
                    if failure:
                        raise KafkaClientError(failure)
        return offsets

    def wait_committed_offset(
        self,
        group: str,
        topic: str,
        partition: int,
        expected: int,
        timeout: float = 10.0,
    ) -> int:
        deadline = time.monotonic() + timeout
        current = -1
        while time.monotonic() < deadline:
            current = self.committed_offsets(
                group,
                topic,
                [partition],
                timeout=min(2.0, timeout),
            ).get(partition, -1)
            if current == expected:
                return current
            time.sleep(0.1)
        return current

    def delete_group(self, group: str, timeout: float = 5.0) -> None:
        try:
            futures = self._admin.delete_consumer_groups(
                [group],
                request_timeout=timeout,
            )
            for future in futures.values():
                self._wait_future(
                    future,
                    timeout,
                    ignore_codes=(
                        KafkaError.GROUP_ID_NOT_FOUND,
                        KafkaError.GROUP_AUTHORIZATION_FAILED,
                    ),
                )
        except Exception:
            # Cleanup не должен маскировать результат теста.
            return
