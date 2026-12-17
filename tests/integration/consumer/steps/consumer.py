from __future__ import annotations

import threading
import time
from typing import Any, Callable

from src.clients.kafka import KafkaClient, KafkaConfig
from src.services.consumer_service import ConsumerService
from src.services.events_service import EventsService


class _RecordingConsumer:
    def __init__(
        self,
        consumer,
        on_subscribe: Callable[[list[str]], None],
    ) -> None:
        self._consumer = consumer
        self._on_subscribe = on_subscribe

    def subscribe(self, topics, **kwargs):
        self._on_subscribe(sorted(topics))
        return self._consumer.subscribe(topics, **kwargs)

    def __getattr__(self, name: str):
        return getattr(self._consumer, name)


class _RecordingKafkaClient(KafkaClient):
    def __init__(
        self,
        config: KafkaConfig,
        on_subscribe: Callable[[list[str]], None],
    ) -> None:
        super().__init__(config)
        self._on_subscribe = on_subscribe

    def create_consumer(self, **overrides):
        consumer = super().create_consumer(**overrides)
        return _RecordingConsumer(consumer, self._on_subscribe)


class ConsumerTestService:
    def __init__(
        self,
        config: KafkaConfig,
        events_service: EventsService,
        *,
        buffer_size: int = 500,
        dedup_size: int = 10000,
    ) -> None:
        self.config = config
        self.events_service = events_service
        self._lock = threading.Lock()
        self._received: list[dict[str, Any]] = []
        self._errors: list[str] = []
        self._subscribed_topics: list[str] | None = None
        self.kafka_client = _RecordingKafkaClient(
            config,
            self._record_subscription,
        )
        self.service = ConsumerService(
            config,
            self.kafka_client,
            events_service,
            on_event=self._on_event,
            error_callback=self._on_error,
            buffer_size=buffer_size,
            dedup_size=dedup_size,
        )

    def _record_subscription(self, topics: list[str]) -> None:
        with self._lock:
            self._subscribed_topics = list(topics)

    def _on_event(self, payload: dict[str, Any]) -> None:
        with self._lock:
            self._received.append(payload)

    def _on_error(self, message: str) -> None:
        with self._lock:
            self._errors.append(message)

    @property
    def status(self):
        return self.service.status

    @property
    def status_snapshot(self) -> dict[str, Any]:
        return self.service.status_snapshot()

    @property
    def errors(self) -> list[str]:
        with self._lock:
            return list(self._errors)

    @property
    def received(self) -> list[dict[str, Any]]:
        with self._lock:
            return list(self._received)

    @property
    def has_thread(self) -> bool:
        thread = self.service._thread
        return thread is not None and thread.is_alive()

    @property
    def has_consumer(self) -> bool:
        return self.service._consumer is not None

    @property
    def subscribed_topics(self) -> list[str] | None:
        with self._lock:
            return (
                list(self._subscribed_topics)
                if self._subscribed_topics is not None
                else None
            )

    def start(self) -> None:
        self.service.start()

    def stop(self) -> None:
        self.service.stop()

    def stop_twice(self) -> None:
        self.service.stop()
        self.service.stop()

    def wait_until(
        self,
        predicate: Callable[[], bool],
        *,
        timeout: float = 5.0,
        interval: float = 0.02,
    ) -> bool:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if predicate():
                return True
            time.sleep(interval)
        return predicate()

    def wait_for_events(self, count: int, *, timeout: float = 5.0) -> bool:
        return self.wait_until(
            lambda: len(self.received) >= count,
            timeout=timeout,
        )

    def wait_for_consumer(self, *, timeout: float = 5.0) -> bool:
        return self.wait_until(lambda: self.has_consumer, timeout=timeout)

    def wait_for_subscription(self, *, timeout: float = 5.0) -> bool:
        return self.wait_until(
            lambda: self.subscribed_topics is not None,
            timeout=timeout,
        )

    def wait_for_errors(
        self,
        predicate: Callable[[str], bool],
        *,
        count: int = 1,
        timeout: float = 5.0,
    ) -> bool:
        return self.wait_until(
            lambda: sum(1 for item in self.errors if predicate(item)) >= count,
            timeout=timeout,
        )

    def wait_for_available(self, available: bool, *, timeout: float = 5.0) -> bool:
        return self.wait_until(
            lambda: self.status.available is available,
            timeout=timeout,
        )

    def buffer_events(self, limit: int = 1000) -> list[dict[str, Any]]:
        return self.service.snapshot_events(limit)

    def close(self) -> None:
        self.service.stop()
