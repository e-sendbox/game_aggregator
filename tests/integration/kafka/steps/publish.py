from __future__ import annotations

from ..clients.producer import Delivery, KafkaProducerClient, MessageSpec
from ..data.envelope import EventEnvelope


class PublishSteps:
    def __init__(self, producer: KafkaProducerClient) -> None:
        self.producer = producer

    def event(
        self,
        topic: str,
        event: EventEnvelope,
        *,
        key: bytes | str | None = None,
        headers: list[tuple[str, bytes | str | None]] | None = None,
        partition: int | None = None,
        timeout: float = 10.0,
    ) -> Delivery:
        return self.producer.send(
            MessageSpec(
                topic=topic,
                value=event.to_bytes(),
                key=key,
                headers=headers,
                partition=partition,
            ),
            timeout=timeout,
        )

    def batch(
        self,
        topic: str,
        events: list[EventEnvelope],
        *,
        key: bytes | str | None = None,
        headers: list[tuple[str, bytes | str | None]] | None = None,
        partition: int | None = None,
        timeout: float = 10.0,
    ) -> list[Delivery]:
        messages = [
            MessageSpec(
                topic=topic,
                value=event.to_bytes(),
                key=key,
                headers=headers,
                partition=partition,
            )
            for event in events
        ]
        return self.producer.send_many(messages, timeout=timeout)

    def duplicate(
        self,
        topic: str,
        event: EventEnvelope,
        *,
        key: bytes | str | None = None,
        timeout: float = 10.0,
    ) -> list[Delivery]:
        return self.batch(topic, [event, event], key=key, timeout=timeout)

    def close(self) -> None:
        self.producer.close()
