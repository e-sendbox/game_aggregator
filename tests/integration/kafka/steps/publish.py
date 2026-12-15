from __future__ import annotations

from ..clients.producer import DeliveryResult, KafkaProducer
from ..data.envelope import EventEnvelope


class PublishSteps:
    def __init__(self, producer: KafkaProducer) -> None:
        self._producer = producer

    def event(
        self,
        topic: str,
        event: EventEnvelope | bytes | str,
        *,
        key: bytes | str | None = None,
        headers: list[tuple[str, bytes | str | None]] | None = None,
        partition: int | None = None,
    ) -> DeliveryResult:
        return self._producer.publish(
            topic,
            event,
            key=key,
            headers=headers,
            partition=partition,
        )

    def batch(
        self,
        topic: str,
        events: list[EventEnvelope | bytes | str],
        *,
        keys: list[bytes | str | None] | None = None,
        headers: list[tuple[str, bytes | str | None]] | None = None,
        partitions: list[int | None] | None = None,
    ) -> list[DeliveryResult]:
        return self._producer.publish_many(
            topic,
            events,
            keys=keys,
            headers=headers,
            partitions=partitions,
        )

    def duplicate(
        self,
        topic: str,
        event: EventEnvelope,
        *,
        key: bytes | str | None = None,
        headers: list[tuple[str, bytes | str | None]] | None = None,
    ) -> list[DeliveryResult]:
        return [
            self.event(topic, event, key=key, headers=headers),
            self.event(topic, event, key=key, headers=headers),
        ]

    def close(self) -> None:
        self._producer.close()
