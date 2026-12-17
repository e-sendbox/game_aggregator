from __future__ import annotations

from src.services.events_service import EventEnvelope, EventsService

from ..clients.producer import PublishedRecord, TestProducer
from ..data.event_catalog import EVENT_TOPIC_KEY
from .topics import TopicSteps


class PublishSteps:
    def __init__(
        self,
        producer: TestProducer,
        topics: TopicSteps,
        events: EventsService,
    ) -> None:
        self._producer = producer
        self._topics = topics
        self._events = events

    def publish_event(
        self,
        event: EventEnvelope,
        *,
        topic_key: str | None = None,
        partition: int | None = None,
    ) -> PublishedRecord:
        key = self._events.key_for(event)
        target_key = topic_key or EVENT_TOPIC_KEY[event.event_type]
        return self._producer.publish_raw(
            self._topics.for_key(target_key),
            event.to_bytes(),
            key=key.encode("utf-8") if key else None,
            partition=partition,
        )

    def publish_events(
        self,
        items: list[tuple[str, EventEnvelope]],
        *,
        partitions: list[int | None] | None = None,
    ) -> list[PublishedRecord]:
        results: list[PublishedRecord] = []
        for index, (topic_key, event) in enumerate(items):
            partition = (
                partitions[index]
                if partitions is not None and index < len(partitions)
                else None
            )
            results.append(
                self.publish_event(
                    event,
                    topic_key=topic_key,
                    partition=partition,
                )
            )
        return results

    def publish_many_events(
        self,
        events: list[EventEnvelope],
        *,
        topic_key: str = "runs",
        partition: int | None = None,
    ) -> int:
        topic = self._topics.for_key(topic_key)
        records = []
        for event in events:
            key = self._events.key_for(event)
            records.append(
                (
                    topic,
                    event.to_bytes(),
                    key.encode("utf-8") if key else None,
                    partition,
                )
            )
        return self._producer.publish_many(records)

    def publish_raw(
        self,
        topic_key: str,
        value: bytes,
        *,
        key: bytes | None = None,
        partition: int | None = None,
    ) -> PublishedRecord:
        return self._producer.publish_raw(
            self._topics.for_key(topic_key),
            value,
            key=key,
            partition=partition,
        )
