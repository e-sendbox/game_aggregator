from __future__ import annotations

import threading
import time
from collections import OrderedDict, deque
from typing import Any, Callable

from confluent_kafka import Consumer, KafkaError, TopicPartition

from src.clients.kafka import KafkaClient, KafkaConfig, error_details
from src.services.consumer_order import OrderedEventBuffer, ReadyEvent
from src.services.events_service import EventEnvelope, EventsService

_AUTH_ERRORS = {
    "_AUTHENTICATION",
    "SASL_AUTHENTICATION_FAILED",
}
_MAX_BATCH_SIZE = 500


class DedupCache:
    def __init__(self, maxsize: int = 10000) -> None:
        self.maxsize = maxsize
        self._seen: OrderedDict[str, None] = OrderedDict()

    def add(self, event_id: str) -> bool:
        if event_id in self._seen:
            return False
        self._seen[event_id] = None
        if len(self._seen) > self.maxsize:
            self._seen.popitem(last=False)
        return True


class ConsumerService:
    def __init__(
        self,
        config: KafkaConfig,
        kafka_client: KafkaClient,
        events_service: EventsService,
        *,
        on_event: Callable[[dict[str, Any]], None] | None = None,
        error_callback: Callable[[str], None] | None = None,
        buffer_size: int = 500,
        dedup_size: int = 10000,
    ) -> None:
        self.config = config
        self.kafka_client = kafka_client
        self.events_service = events_service
        self.status = kafka_client.status
        self._on_event = on_event
        self._error_callback = error_callback
        self._dedup = DedupCache(dedup_size)
        self._buffer: deque[dict[str, Any]] = deque(maxlen=buffer_size)
        self._order_buffer = OrderedEventBuffer(
            window_seconds=config.consumer_order_window_ms / 1000.0
        )
        self._lock = threading.Lock()
        self._offsets_lock = threading.Lock()
        self._processed_offsets: dict[tuple[str, int], int] = {}
        self._committed_offsets: dict[tuple[str, int], int] = {}
        self._stop_event = threading.Event()
        self._thread: threading.Thread | None = None
        self._consumer: Consumer | None = None
        self._fatal_halt = False
        order_window = config.consumer_order_window_ms / 1000.0
        self._poll_timeout = max(0.01, min(0.1, order_window or 0.05))

    @property
    def enabled(self) -> bool:
        return self.config.enabled

    def _log_error(self, message: str) -> None:
        if self._error_callback is not None:
            try:
                self._error_callback(message)
            except Exception:
                pass

    @staticmethod
    def _error_name(err) -> str:
        name, _, _ = error_details(err)
        return name or type(err).__name__

    def _halt(self, error: object) -> None:
        self._fatal_halt = True
        self.status.mark_unavailable(error)

    def _on_kafka_error(self, err) -> None:
        if err is None:
            return
        name = self._error_name(err)
        self._log_error(f"kafka consumer error: {err}")
        if name in _AUTH_ERRORS:
            self._halt(err)

    def _create_consumer(self) -> Consumer:
        consumer = self.kafka_client.create_consumer(
            group_id=self.config.consumer_group,
            auto_offset_reset=self.config.consumer_auto_offset_reset,
            error_cb=self._on_kafka_error,
        )
        topics = list(
            dict.fromkeys(
                topic for topic in self.config.topics.values() if topic
            )
        )
        consumer.subscribe(topics)
        return consumer

    def _close_consumer(self) -> None:
        consumer = self._consumer
        self._consumer = None
        if consumer is not None:
            try:
                consumer.close()
            except Exception:
                pass

    def _record_processed(
        self,
        topic: str,
        partition: int,
        offset: int,
    ) -> None:
        key = (topic, partition)
        next_offset = offset + 1
        with self._offsets_lock:
            current = self._processed_offsets.get(key)
            if current is None or next_offset > current:
                self._processed_offsets[key] = next_offset

    def _commit_processed(self) -> None:
        with self._offsets_lock:
            snapshot = dict(self._processed_offsets)
            to_commit = {
                key: value
                for key, value in snapshot.items()
                if value > self._committed_offsets.get(key, -1)
            }
            already_committed = [
                key
                for key, value in snapshot.items()
                if value <= self._committed_offsets.get(key, -1)
            ]
            for key in already_committed:
                if self._processed_offsets.get(key) == snapshot[key]:
                    del self._processed_offsets[key]
        if not to_commit:
            return
        consumer = self._consumer
        if consumer is None:
            return
        offsets = [
            TopicPartition(topic, partition, next_offset)
            for (topic, partition), next_offset in sorted(to_commit.items())
        ]
        try:
            consumer.commit(asynchronous=False, offsets=offsets)
        except Exception as exc:
            self._log_error(f"kafka consumer commit failed: {exc}")
            return
        with self._offsets_lock:
            for key, next_offset in to_commit.items():
                self._committed_offsets[key] = max(
                    self._committed_offsets.get(key, -1),
                    next_offset,
                )
                if self._processed_offsets.get(key) == next_offset:
                    del self._processed_offsets[key]

    def _emit_ready(self, ready: list[ReadyEvent]) -> None:
        for item in ready:
            payload = item.event
            with self._lock:
                self._buffer.append(payload)
            self.status.mark_available()
            if self._on_event is not None:
                try:
                    self._on_event(payload)
                except Exception as exc:
                    self._log_error(
                        f"kafka consumer callback failed: {exc}"
                    )
            self._record_processed(item.topic, item.partition, item.offset)

    def _release_ready(self, *, force: bool = False) -> None:
        ready = self._order_buffer.release(
            time.monotonic(),
            force=force,
        )
        self._emit_ready(ready)

    def _process_batch(self, messages: list[Any]) -> None:
        if not messages:
            return
        invalid_count = 0
        for msg in messages:
            topic = msg.topic()
            partition = msg.partition()
            offset = msg.offset()
            try:
                event: EventEnvelope = self.events_service.parse(
                    msg.value() or b""
                )
            except Exception as exc:
                self._log_error(
                    "kafka consumer.error: invalid event "
                    f"topic={topic} partition={partition} "
                    f"offset={offset}: {exc}"
                )
                invalid_count += 1
                continue

            if not self._dedup.add(event.event_id):
                self._record_processed(topic, partition, offset)
                continue

            self._order_buffer.add(
                event.to_dict(),
                topic=topic,
                partition=partition,
                offset=offset,
                received_at=time.monotonic(),
            )

        self._release_ready(force=invalid_count > 0)
        self._commit_processed()

        if invalid_count:
            summary = (
                "kafka consumer.error: invalid batch: "
                f"{invalid_count} of {len(messages)} messages failed; "
                "disabling broker"
            )
            self._log_error(summary)
            self._halt(summary)

    def _handle_message(self, msg) -> None:
        self._process_batch([msg])

    def _poll_batch(self) -> tuple[list[Any], bool]:
        consumer = self._consumer
        if consumer is None:
            return [], False
        messages: list[Any] = []
        first = True
        while len(messages) < _MAX_BATCH_SIZE:
            timeout = self._poll_timeout if first else 0.0
            first = False
            try:
                msg = consumer.poll(timeout)
            except Exception as exc:
                name = self._error_name(exc)
                self._log_error(f"kafka consumer poll failed: {exc}")
                if name in _AUTH_ERRORS:
                    self._halt(exc)
                    return messages, True
                self._commit_processed()
                self._stop_event.wait(
                    min(1.0, self.config.retry_interval)
                )
                return messages, False
            if msg is None:
                break
            err = msg.error()
            if err is not None:
                if err.code() == KafkaError._PARTITION_EOF:
                    continue
                name = self._error_name(err)
                self._log_error(f"kafka consumer poll error: {err}")
                if name in _AUTH_ERRORS:
                    self._halt(err)
                    return messages, True
                break
            messages.append(msg)
        return messages, False

    def _run(self) -> None:
        try:
            while not self._stop_event.is_set():
                if self._fatal_halt:
                    self._stop_event.wait(0.05)
                    continue
                if not self.kafka_client.ensure_available():
                    self._stop_event.wait(
                        min(1.0, self.config.retry_interval)
                    )
                    continue
                if self._consumer is None:
                    try:
                        self._consumer = self._create_consumer()
                    except Exception as exc:
                        self.status.mark_unavailable(exc)
                        self._log_error(
                            f"kafka consumer init failed: {exc}"
                        )
                        self._stop_event.wait(self.config.retry_interval)
                        continue
                messages, fatal = self._poll_batch()
                if fatal:
                    continue
                if messages:
                    self._process_batch(messages)
                else:
                    self._release_ready()
                    self._commit_processed()
        finally:
            self._commit_processed()
            self._close_consumer()

    def start(self) -> None:
        if not self.config.enabled:
            return
        if self._thread is not None and self._thread.is_alive():
            return
        self._stop_event.clear()
        self._fatal_halt = False
        self._thread = threading.Thread(
            target=self._run, name="kafka-log-consumer", daemon=True
        )
        self._thread.start()

    def stop(self, timeout: float = 5.0) -> None:
        self._stop_event.set()
        thread = self._thread
        if thread is not None:
            thread.join(timeout)
            if thread.is_alive():
                self._close_consumer()
                thread.join(2.0)
        if self._consumer is not None:
            self._commit_processed()
            self._close_consumer()

    def snapshot_events(self, limit: int = 200) -> list[dict[str, Any]]:
        with self._lock:
            items = list(self._buffer)
        return items[-limit:] if limit else []

    def format_line(self, event: dict[str, Any]) -> str:
        return self.events_service.format_line(event)

    def snapshot_lines(self, limit: int = 200) -> list[str]:
        return [self.format_line(event) for event in self.snapshot_events(limit)]

    def status_snapshot(self) -> dict[str, Any]:
        return self.status.snapshot()
