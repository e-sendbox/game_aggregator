from __future__ import annotations

import pytest

from src.clients.kafka import KafkaConfig, KafkaStatus
from src.services.consumer_service import ConsumerService, DedupCache
from src.services.events_service import EventsService


class FakeError:
    def __init__(self, name: str) -> None:
        self._name = name

    def name(self) -> str:
        return self._name

    def code(self) -> int:
        return -1

    def __str__(self) -> str:
        return f"KafkaError({self._name})"


class FakeMessage:
    def __init__(
        self,
        value: bytes,
        topic: str = "telemetry.runs",
        offset: int = 0,
        partition: int = 0,
    ) -> None:
        self._value = value
        self._topic = topic
        self._offset = offset
        self._partition = partition

    def value(self):
        return self._value

    def topic(self):
        return self._topic

    def partition(self):
        return self._partition

    def offset(self):
        return self._offset

    def error(self):
        return None


class FakeConsumer:
    def __init__(self) -> None:
        self.commits: list[dict] = []
        self.closed = False

    def commit(self, asynchronous=True, offsets=None):
        self.commits.append(
            {"asynchronous": asynchronous, "offsets": offsets}
        )

    def close(self):
        self.closed = True


class FakeKafkaClient:
    def __init__(self, enabled: bool = True) -> None:
        self.config = KafkaConfig(
            enabled=enabled,
            consumer_order_window_ms=0,
            retry_interval=0.0,
        )
        self.status = KafkaStatus(enabled)
        if enabled:
            self.status.mark_available()

    def ensure_available(self) -> bool:
        return self.config.enabled and self.status.available


def make_service(*, window_ms: int = 0):
    events = EventsService()
    kafka = FakeKafkaClient()
    kafka.config = KafkaConfig(
        enabled=True,
        consumer_order_window_ms=window_ms,
        retry_interval=0.0,
    )
    received = []
    errors = []
    service = ConsumerService(
        kafka.config,
        kafka,
        events,
        on_event=received.append,
        error_callback=errors.append,
    )
    consumer = FakeConsumer()
    service._consumer = consumer
    return service, events, kafka, consumer, received, errors


def test_dedup_cache_evicts_oldest():
    cache = DedupCache(maxsize=2)
    assert cache.add("a") is True
    assert cache.add("b") is True
    assert cache.add("a") is False
    assert cache.add("c") is True
    assert cache.add("a") is True


def test_handle_message_dedups_and_buffers_events():
    service, events, _, consumer, received, errors = make_service()
    event = events.make_event("run.started", run_id="run-1", message="start")
    raw = event.to_bytes()

    service._process_batch(
        [
            FakeMessage(raw, offset=0),
            FakeMessage(raw, offset=1),
        ]
    )

    assert len(service.snapshot_events()) == 1
    assert received == [event.to_dict()]
    assert service.snapshot_lines() == [events.format_line(event.to_dict())]
    assert len(consumer.commits) == 1
    commit = consumer.commits[0]
    assert commit["asynchronous"] is False
    assert [
        (tp.topic, tp.partition, tp.offset) for tp in commit["offsets"]
    ] == [("telemetry.runs", 0, 2)]
    assert errors == []


def test_invalid_json_disables_broker_without_commit():
    service, _, kafka, consumer, received, errors = make_service()

    service._process_batch([FakeMessage(b"{not-json", offset=0)])

    assert received == []
    assert service.snapshot_events() == []
    assert consumer.commits == []
    assert any(
        "invalid event" in error
        and "topic=telemetry.runs" in error
        and "partition=0" in error
        and "offset=0" in error
        for error in errors
    )
    assert any(
        "invalid batch: 1 of 1 messages failed; disabling broker" in error
        for error in errors
    )
    assert kafka.status.available is False
    assert service._fatal_halt is True


def test_batch_with_broken_message_processes_valid_and_disables_broker():
    service, events, kafka, consumer, received, errors = make_service()
    first = events.make_event("run.started", run_id="run-1", message="first")
    second = events.make_event("run.started", run_id="run-1", message="second")

    service._process_batch(
        [
            FakeMessage(first.to_bytes(), offset=0),
            FakeMessage(b"{broken", offset=1),
            FakeMessage(second.to_bytes(), offset=2),
        ]
    )

    assert len(service.snapshot_events()) == 2
    assert received == [first.to_dict(), second.to_dict()]
    assert len(consumer.commits) == 1
    commit = consumer.commits[0]
    assert commit["asynchronous"] is False
    assert [
        (tp.topic, tp.partition, tp.offset) for tp in commit["offsets"]
    ] == [("telemetry.runs", 0, 3)]
    assert any(
        "invalid event" in error and "offset=1" in error
        for error in errors
    )
    assert any(
        "invalid batch: 1 of 3 messages failed; disabling broker" in error
        for error in errors
    )
    assert kafka.status.available is False
    assert service._fatal_halt is True


@pytest.mark.parametrize(
    "error_name",
    ["_TRANSPORT", "_ALL_BROKERS_DOWN"],
)
def test_transient_errors_keep_consumer_available(error_name):
    service, _, kafka, _, _, errors = make_service()

    service._on_kafka_error(FakeError(error_name))

    assert kafka.status.available is True
    assert service._fatal_halt is False
    assert any(error_name in error for error in errors)


@pytest.mark.parametrize(
    "error_name",
    ["_AUTHENTICATION", "SASL_AUTHENTICATION_FAILED"],
)
def test_auth_errors_disable_broker(error_name):
    service, _, kafka, _, _, errors = make_service()

    service._on_kafka_error(FakeError(error_name))

    assert kafka.status.available is False
    assert service._fatal_halt is True
    assert any(error_name in error for error in errors)


def test_stop_commits_processed_offsets_and_closes_consumer():
    service, _, _, consumer, _, _ = make_service()
    service._record_processed("telemetry.runs", 0, 5)

    service.stop()

    assert len(consumer.commits) == 1
    commit = consumer.commits[0]
    assert commit["asynchronous"] is False
    assert [
        (tp.topic, tp.partition, tp.offset) for tp in commit["offsets"]
    ] == [("telemetry.runs", 0, 6)]
    assert consumer.closed is True


def test_disabled_consumer_does_not_start_thread():
    kafka = FakeKafkaClient(enabled=False)
    service = ConsumerService(kafka.config, kafka, EventsService())
    service.start()
    assert service._thread is None
    service.stop()
