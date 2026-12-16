from __future__ import annotations

import time
from dataclasses import dataclass

from confluent_kafka import OFFSET_INVALID, Consumer, KafkaError, TopicPartition

from src.clients.kafka import KafkaConfig
from src.services.events_service import EventEnvelope


@dataclass(frozen=True)
class ProbeMessage:
    topic: str
    partition: int
    offset: int
    key: bytes | None
    value: bytes
    headers: list[tuple[str, bytes | None]]
    timestamp: tuple[int, int]

    def event(self) -> EventEnvelope:
        return EventEnvelope.from_bytes(self.value)


class ProbeConsumer:
    def __init__(self, config: KafkaConfig, *, group_id: str) -> None:
        self._consumer = Consumer(
            config.consumer_config(
                group_id=group_id,
                auto_offset_reset="earliest",
            )
        )
        self.group_id = group_id

    def _to_message(self, msg) -> ProbeMessage:
        return ProbeMessage(
            topic=msg.topic(),
            partition=msg.partition(),
            offset=msg.offset(),
            key=msg.key(),
            value=msg.value() or b"",
            headers=list(msg.headers() or []),
            timestamp=msg.timestamp(),
        )

    def _assign_all(self, topic: str) -> list[int]:
        metadata = self._consumer.list_topics(topic=topic, timeout=5)
        topic_metadata = metadata.topics.get(topic)
        if topic_metadata is None:
            raise RuntimeError(f"topic not found: {topic}")
        partitions = sorted(topic_metadata.partitions.keys())
        self._consumer.assign(
            [
                TopicPartition(topic, partition, OFFSET_INVALID)
                for partition in partitions
            ]
        )
        return partitions

    def read_topic(
        self,
        topic: str,
        *,
        expected: int | None = None,
        timeout: float = 5.0,
        idle_timeout: float = 0.3,
    ) -> list[ProbeMessage]:
        if expected == 0:
            return []
        self._assign_all(topic)
        messages: list[ProbeMessage] = []
        deadline = time.monotonic() + timeout
        last_activity = time.monotonic()
        while time.monotonic() < deadline:
            if expected is not None and len(messages) >= expected:
                break
            msg = self._consumer.poll(0.1)
            if msg is None:
                if (
                    expected is None
                    and time.monotonic() - last_activity >= idle_timeout
                ):
                    break
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                raise RuntimeError(f"probe consumer error: {msg.error()}")
            messages.append(self._to_message(msg))
            last_activity = time.monotonic()
        return messages

    def close(self) -> None:
        try:
            self._consumer.close()
        except Exception:
            pass
