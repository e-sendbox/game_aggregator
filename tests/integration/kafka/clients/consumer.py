from __future__ import annotations

import time
from dataclasses import dataclass
from typing import Iterable

from confluent_kafka import OFFSET_BEGINNING, Consumer, KafkaError, TopicPartition

from ..data.envelope import EventEnvelope
from .errors import KafkaClientError, failure_from_error, failure_from_exception


@dataclass(frozen=True)
class ConsumedMessage:
    topic: str
    partition: int
    offset: int
    key: bytes | None
    value: bytes
    headers: list[tuple[str, bytes | None]]
    timestamp: tuple[int, int]

    @property
    def event(self) -> EventEnvelope:
        return EventEnvelope.from_bytes(self.value)

    def header(self, name: str) -> bytes | None:
        for key, value in self.headers:
            if key == name:
                return value
        return None


class KafkaConsumerClient:
    def __init__(self, config: dict) -> None:
        self._consumer = Consumer(config)

    def subscribe(self, topics: Iterable[str]) -> None:
        self._consumer.subscribe(list(topics))

    def assign(
        self,
        topic: str,
        partitions: Iterable[int],
        offsets: dict[int, int] | None = None,
    ) -> None:
        assignments = []
        for partition in partitions:
            offset = offsets.get(partition, OFFSET_BEGINNING) if offsets else OFFSET_BEGINNING
            assignments.append(TopicPartition(topic, partition, offset))
        self._consumer.assign(assignments)

    def seek(self, topic: str, partition: int, offset: int) -> None:
        self._consumer.seek(TopicPartition(topic, partition, offset))

    def poll(self, timeout: float = 1.0) -> ConsumedMessage | None:
        try:
            message = self._consumer.poll(timeout)
        except Exception as exc:
            raise KafkaClientError(failure_from_exception(exc)) from exc
        if message is None:
            return None
        error = message.error()
        if error is not None:
            if error.code() == KafkaError._PARTITION_EOF:
                return None
            failure = failure_from_error(error)
            if failure is None:
                return None
            raise KafkaClientError(failure)
        return ConsumedMessage(
            topic=message.topic(),
            partition=message.partition(),
            offset=message.offset(),
            key=message.key(),
            value=message.value(),
            headers=list(message.headers() or []),
            timestamp=message.timestamp(),
        )

    def poll_many(
        self,
        limit: int,
        timeout: float = 10.0,
        idle_timeout: float = 0.5,
    ) -> list[ConsumedMessage]:
        deadline = time.monotonic() + timeout
        last_message_at = time.monotonic()
        messages: list[ConsumedMessage] = []
        while len(messages) < limit and time.monotonic() < deadline:
            remaining = deadline - time.monotonic()
            message = self.poll(min(0.5, max(0.01, remaining)))
            if message is None:
                if messages and time.monotonic() - last_message_at >= idle_timeout:
                    break
                continue
            messages.append(message)
            last_message_at = time.monotonic()
        return messages

    def commit(self) -> None:
        try:
            self._consumer.commit(asynchronous=False)
        except Exception as exc:
            raise KafkaClientError(failure_from_exception(exc)) from exc

    def committed(
        self,
        topic: str,
        partitions: Iterable[int],
        timeout: float = 5.0,
    ) -> dict[int, int]:
        request = [TopicPartition(topic, partition) for partition in partitions]
        try:
            values = self._consumer.committed(request, timeout=timeout)
        except Exception as exc:
            raise KafkaClientError(failure_from_exception(exc)) from exc
        result: dict[int, int] = {}
        for topic_partition in values or []:
            if topic_partition.error is not None:
                failure = failure_from_error(topic_partition.error)
                if failure:
                    raise KafkaClientError(failure)
            result[topic_partition.partition] = int(topic_partition.offset)
        return result

    def position(
        self,
        topic: str,
        partitions: Iterable[int],
        timeout: float = 5.0,
    ) -> dict[int, int]:
        request = [TopicPartition(topic, partition) for partition in partitions]
        try:
            values = self._consumer.position(request, timeout=timeout)
        except Exception as exc:
            raise KafkaClientError(failure_from_exception(exc)) from exc
        return {tp.partition: int(tp.offset) for tp in values or []}

    def close(self) -> None:
        try:
            self._consumer.close()
        except Exception:
            pass
