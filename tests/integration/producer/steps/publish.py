from __future__ import annotations

import threading
from dataclasses import dataclass
from typing import Any

from src.clients.kafka import KafkaCheckResult
from src.services.events_service import EventEnvelope, EventsService
from src.services.publisher_service import DeliveryResult, PublisherService

from ..clients.kafka_client import FaultKafkaClient
from ..data.datasets import EventDatasetFactory, new_run_id
from .faults import FaultSteps


@dataclass(frozen=True)
class PublishOutcome:
    event: EventEnvelope
    result: DeliveryResult


class ProducerTestService:
    def __init__(
        self,
        *,
        config,
        kafka_client: FaultKafkaClient,
        events_service: EventsService,
        publisher: PublisherService,
        errors: list[str],
    ) -> None:
        self.config = config
        self.kafka_client = kafka_client
        self.events_service = events_service
        self.publisher = publisher
        self._errors = errors
        self.datasets = EventDatasetFactory(events_service)
        self.faults = FaultSteps(kafka_client)

    @property
    def status(self):
        return self.publisher.status

    @property
    def has_live_producer(self) -> bool:
        return self.publisher._producer is not None

    @property
    def errors(self) -> list[str]:
        return list(self._errors)

    def topic_name(self, logical_key: str = "runs") -> str:
        return self.config.topics[logical_key]

    def build_minimal(
        self,
        *,
        run_id: str | None = None,
        message: str = "minimal event",
        entity: dict[str, Any] | None = None,
    ) -> EventEnvelope:
        return self.datasets.minimal(
            run_id=run_id,
            message=message,
            entity=entity,
        )

    def build_full(
        self,
        *,
        run_id: str | None = None,
        message: str = "full event",
        **kwargs: Any,
    ) -> EventEnvelope:
        return self.datasets.full(
            run_id=run_id,
            message=message,
            **kwargs,
        )

    def build_event(
        self,
        event_type: str,
        *,
        run_id: str | None = None,
        game_slug: str = "test-game",
        message: str = "typed event",
        entity: dict[str, Any] | None = None,
        data: dict[str, Any] | None = None,
        error: dict[str, Any] | None = None,
    ) -> EventEnvelope:
        return self.datasets.typed(
            event_type,
            run_id=run_id,
            game_slug=game_slug,
            message=message,
            entity=entity,
            data=data,
            error=error,
        )

    def build_special(self, *, run_id: str | None = None) -> EventEnvelope:
        return self.datasets.special_chars(run_id=run_id)

    def build_nested(self, *, run_id: str | None = None) -> EventEnvelope:
        return self.datasets.nested_boundary(run_id=run_id)

    def connect(self) -> KafkaCheckResult:
        return self.kafka_client.check()

    def publish_envelope(self, event: EventEnvelope) -> DeliveryResult:
        return self.publisher.publish(event)

    def publish_minimal(self, **kwargs: Any) -> PublishOutcome:
        event = self.build_minimal(**kwargs)
        return PublishOutcome(event=event, result=self.publisher.publish(event))

    def publish_full(self, **kwargs: Any) -> PublishOutcome:
        event = self.build_full(**kwargs)
        return PublishOutcome(event=event, result=self.publisher.publish(event))

    def publish_special(self, **kwargs: Any) -> PublishOutcome:
        event = self.build_special(**kwargs)
        return PublishOutcome(event=event, result=self.publisher.publish(event))

    def publish_nested(self, **kwargs: Any) -> PublishOutcome:
        event = self.build_nested(**kwargs)
        return PublishOutcome(event=event, result=self.publisher.publish(event))

    def publish_event(self, event_type: str, **kwargs: Any) -> PublishOutcome:
        event = self.build_event(event_type, **kwargs)
        return PublishOutcome(event=event, result=self.publisher.publish(event))

    def publish_unknown_event_type(
        self,
        event_type: str = "unknown.event",
        *,
        run_id: str | None = None,
    ) -> DeliveryResult:
        return self.publisher.emit(
            event_type,
            run_id=run_id or new_run_id(),
            message="unknown event",
        )

    def publish_invalid_serialization(
        self,
        *,
        run_id: str | None = None,
    ) -> DeliveryResult:
        event = self.datasets.invalid_serialization(run_id=run_id)
        return self.publisher.publish(event)

    def queue_buffered_event(
        self,
        event: EventEnvelope,
        topic_key: str = "game_cards",
    ) -> threading.Event:
        delivered = threading.Event()

        def on_delivery(err, msg) -> None:
            if err is None:
                delivered.set()

        self.kafka_client.queue_buffered(
            self.topic_name(topic_key),
            value=event.to_bytes(),
            key=self.events_service.key_for(event).encode("utf-8"),
            callback=on_delivery,
        )
        return delivered

    def flush(self, timeout: float = 5.0) -> None:
        self.publisher.flush(timeout)

    def close(self) -> None:
        self.publisher.close()
        self.kafka_client.close_producers()
