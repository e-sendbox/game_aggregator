from __future__ import annotations

import time

import pytest
from confluent_kafka import KafkaError, KafkaException

from src.clients.kafka import (
    KafkaCheckResult,
    KafkaClient,
    KafkaConfig,
    KafkaStatus,
)
from src.services.events_service import EventsService
from src.services.publisher_service import DeliveryResult, PublisherService


class FakeError:
    def __init__(self, name: str, code: int | None = None) -> None:
        self._name = name
        self._code = code

    def name(self) -> str:
        return self._name

    def code(self) -> int | None:
        return self._code

    def __str__(self) -> str:
        return f"error:{self._name}"


class FakeMessage:
    def __init__(self, topic: str, partition: int, offset: int) -> None:
        self._topic = topic
        self._partition = partition
        self._offset = offset

    def topic(self) -> str:
        return self._topic

    def partition(self) -> int:
        return self._partition

    def offset(self) -> int:
        return self._offset


class FakeProducer:
    def __init__(self, outcomes: list[tuple] | None = None) -> None:
        self.outcomes = list(outcomes or [])
        self.produced: list[tuple[str, dict]] = []
        self.polls: list[float] = []
        self.flushed: list[float] = []
        self.error_cb = None
        self._pending: list[tuple] = []
        self._pending_error_cb = None

    def produce(self, topic, **kwargs):
        self.produced.append((topic, kwargs))
        outcome = self.outcomes.pop(0) if self.outcomes else ("success", 0, 0)
        kind = outcome[0]
        if kind == "raise":
            raise outcome[1]
        if kind == "timeout":
            return
        if kind == "error_cb":
            self._pending_error_cb = outcome[1]
            return
        callback = kwargs["callback"]
        if kind == "success":
            msg = FakeMessage(topic, outcome[1], outcome[2])
            self._pending.append((callback, None, msg))
        elif kind == "error":
            self._pending.append((callback, outcome[1], None))

    def poll(self, timeout):
        self.polls.append(timeout)
        if self._pending_error_cb is not None:
            error = self._pending_error_cb
            self._pending_error_cb = None
            if self.error_cb is not None:
                self.error_cb(error)
            return 0
        if self._pending:
            callback, err, msg = self._pending.pop(0)
            callback(err, msg)
            return 1
        if timeout > 0:
            time.sleep(min(timeout, 0.005))
        return 0

    def flush(self, timeout):
        self.flushed.append(timeout)


class FakeKafkaClient:
    def __init__(
        self,
        *,
        enabled: bool = True,
        available: bool = True,
        producer: FakeProducer | None = None,
        delivery_timeout_seconds: float = 0.01,
        health_check_interval_seconds: float = 60.0,
        check_results: list[bool | Exception] | None = None,
        producer_error: Exception | None = None,
    ) -> None:
        self.config = KafkaConfig(
            enabled=enabled,
            delivery_timeout_seconds=delivery_timeout_seconds,
            health_check_interval_seconds=health_check_interval_seconds,
        )
        self.status = KafkaStatus(enabled)
        if enabled and available:
            self.status.mark_available()
        self.producer = producer or FakeProducer()
        self.check_results = list(check_results or [])
        self.check_calls = 0
        self.producer_error = producer_error

    def create_producer(self, **overrides):
        if self.producer_error is not None:
            raise self.producer_error
        self.producer.error_cb = overrides.get("error_cb")
        return self.producer

    def check(self, timeout=None):
        self.check_calls += 1
        if self.check_results:
            item = self.check_results.pop(0)
            if isinstance(item, Exception):
                raise item
            if item:
                self.status.mark_available()
                return KafkaCheckResult(available=True)
            self.status.mark_unavailable("check failed")
            return KafkaCheckResult(
                available=False,
                error_name="CHECK_FAILED",
                error_text="check failed",
            )
        if self.status.available:
            return KafkaCheckResult(available=True)
        return KafkaCheckResult(
            available=False,
            error_name="CHECK_FAILED",
            error_text="check failed",
        )


def make_publisher(
    *,
    producer: FakeProducer | None = None,
    **kwargs,
) -> tuple[PublisherService, FakeKafkaClient, list[str]]:
    kafka = FakeKafkaClient(producer=producer, **kwargs)
    errors: list[str] = []
    publisher = PublisherService(
        kafka.config,
        kafka,
        EventsService(),
        error_callback=errors.append,
    )
    return publisher, kafka, errors


def wait_until(predicate, timeout: float = 1.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.005)
    return predicate()


def test_disabled_publisher_returns_disabled_result():
    config = KafkaConfig(enabled=False)
    client = KafkaClient(config)
    publisher = PublisherService(config, client, EventsService())

    result = publisher.emit("run.started", run_id="run-1", message="start")

    assert isinstance(result, DeliveryResult)
    assert result.ok is False
    assert result.status == "disabled"
    assert result.attempts == 0


def test_successful_publish_returns_delivered_result_and_routes_event():
    producer = FakeProducer([("success", 1, 42)])
    publisher, kafka, errors = make_publisher(producer=producer)

    result = publisher.emit(
        "game.added",
        run_id="run-2",
        stage="enrich",
        entity={"game_slug": "hades"},
        message="added",
    )

    assert result.ok is True
    assert result.status == "delivered"
    assert result.attempts == 1
    assert result.topic == "telemetry.game_cards"
    assert result.partition == 1
    assert result.offset == 42
    assert len(producer.produced) == 1
    topic, kwargs = producer.produced[0]
    assert topic == "telemetry.game_cards"
    assert kwargs["key"] == b"hades"
    assert b'"event_type": "game.added"' in kwargs["value"]
    assert kafka.status.available is True
    assert errors == []
    publisher.close()


def test_retries_same_event_three_times_and_delivers_on_third():
    producer = FakeProducer(
        [
            ("timeout",),
            ("error", FakeError("_TRANSPORT")),
            ("success", 0, 7),
        ]
    )
    publisher, kafka, errors = make_publisher(
        producer=producer,
        delivery_timeout_seconds=0.01,
    )

    result = publisher.emit("run.started", run_id="run-3", message="retry")

    assert result.status == "delivered"
    assert result.attempts == 3
    assert result.offset == 7
    assert len(producer.produced) == 3
    assert producer.produced[0][1]["value"] == producer.produced[2][1]["value"]
    assert kafka.status.available is True
    assert errors == []
    publisher.close()


def test_third_unavailable_error_enters_unavailable_mode_and_skips_next_event():
    producer = FakeProducer([("timeout",), ("timeout",), ("timeout",)])
    publisher, kafka, errors = make_publisher(
        producer=producer,
        delivery_timeout_seconds=0.01,
        health_check_interval_seconds=60.0,
    )

    first = publisher.emit("run.started", run_id="run-4", message="first")

    assert first.ok is False
    assert first.status == "unavailable"
    assert first.attempts == 3
    assert first.error_name == "_MSG_TIMED_OUT"
    assert kafka.status.available is False
    assert len(producer.produced) == 3
    assert errors and "3 attempts" in errors[-1]

    second = publisher.emit("run.started", run_id="run-5", message="second")

    assert second.status == "unavailable"
    assert second.attempts == 0
    assert len(producer.produced) == 3
    assert kafka.check_calls == 0
    publisher.close()


@pytest.mark.parametrize(
    "error_name",
    [
        "MSG_SIZE_TOO_LARGE",
        "INVALID_MSG",
        "INVALID_MSG_SIZE",
        "TOPIC_AUTHORIZATION_FAILED",
        "UNKNOWN_TOPIC_OR_PART",
        "CLUSTER_AUTHORIZATION_FAILED",
    ],
)
def test_rejected_message_is_logged_and_next_event_is_delivered(error_name):
    producer = FakeProducer([("error", FakeError(error_name)), ("success", 0, 5)])
    publisher, kafka, errors = make_publisher(producer=producer)

    first = publisher.emit("run.started", run_id="run-6", message="bad")

    assert first.ok is False
    assert first.status == "rejected"
    assert first.attempts == 1
    assert first.error_name == error_name
    assert kafka.status.available is True
    assert len(producer.produced) == 1
    assert errors and error_name in errors[-1]

    second = publisher.emit("run.started", run_id="run-7", message="good")

    assert second.status == "delivered"
    assert second.attempts == 1
    assert second.offset == 5
    assert len(producer.produced) == 2
    publisher.close()


def test_authentication_error_enters_unavailable_without_retries():
    producer = FakeProducer(
        [("error", FakeError("_AUTHENTICATION")), ("success", 0, 0)]
    )
    publisher, kafka, errors = make_publisher(
        producer=producer,
        health_check_interval_seconds=60.0,
    )

    result = publisher.emit("run.started", run_id="run-8", message="auth")

    assert result.status == "unavailable"
    assert result.attempts == 1
    assert result.error_name == "_AUTHENTICATION"
    assert kafka.status.available is False
    assert len(producer.produced) == 1
    assert errors and "_AUTHENTICATION" in errors[-1]
    publisher.close()


@pytest.mark.parametrize(
    "error_name",
    [
        "MSG_SIZE_TOO_LARGE",
        "INVALID_MSG",
        "INVALID_MSG_SIZE",
        "TOPIC_AUTHORIZATION_FAILED",
        "UNKNOWN_TOPIC_OR_PART",
        "CLUSTER_AUTHORIZATION_FAILED",
    ],
)
def test_rejected_produce_exception_returns_rejected_without_unavailable(
    error_name,
):
    exc = KafkaException(KafkaError(getattr(KafkaError, error_name)))
    producer = FakeProducer([("raise", exc), ("success", 0, 5)])
    publisher, kafka, errors = make_publisher(producer=producer)

    first = publisher.emit("run.started", run_id="run-reject-exc")
    assert first.ok is False
    assert first.status == "rejected"
    assert first.attempts == 1
    assert first.error_name == error_name
    assert kafka.status.available is True
    assert errors and error_name in errors[-1]
    assert kafka.check_calls == 0

    second = publisher.emit("run.started", run_id="run-after-exc")
    assert second.status == "delivered"
    assert second.attempts == 1
    assert second.offset == 5
    assert len(producer.produced) == 2
    publisher.close()


def test_temporary_produce_exception_retries_and_enters_unavailable():
    producer = FakeProducer(
        [
            ("raise", RuntimeError("temporary 1")),
            ("raise", RuntimeError("temporary 2")),
            ("raise", RuntimeError("temporary 3")),
        ]
    )
    publisher, kafka, errors = make_publisher(
        producer=producer,
        health_check_interval_seconds=60.0,
    )

    result = publisher.emit("run.started", run_id="run-temporary-exc")

    assert result.status == "unavailable"
    assert result.attempts == 3
    assert result.error_name == "RuntimeError"
    assert kafka.status.available is False
    assert len(producer.produced) == 3
    assert errors and "3 attempts" in errors[-1]
    publisher.close()


def test_auth_produce_exception_enters_unavailable_without_retries():
    exc = KafkaException(KafkaError(KafkaError._AUTHENTICATION))
    producer = FakeProducer([("raise", exc)])
    publisher, kafka, errors = make_publisher(
        producer=producer,
        health_check_interval_seconds=60.0,
    )

    result = publisher.emit("run.started", run_id="run-auth-exc")

    assert result.status == "unavailable"
    assert result.attempts == 1
    assert result.error_name == "_AUTHENTICATION"
    assert kafka.status.available is False
    assert len(producer.produced) == 1
    assert errors and "_AUTHENTICATION" in errors[-1]
    publisher.close()


def test_error_cb_auth_aborts_after_first_attempt():
    error = KafkaError(KafkaError._AUTHENTICATION)
    producer = FakeProducer([("error_cb", error)])
    publisher, kafka, errors = make_publisher(
        producer=producer,
        delivery_timeout_seconds=0.5,
        health_check_interval_seconds=60.0,
    )

    started = time.monotonic()
    result = publisher.emit("run.started", run_id="run-auth-cb")
    elapsed = time.monotonic() - started

    assert result.status == "unavailable"
    assert result.attempts == 1
    assert result.error_name == "_AUTHENTICATION"
    assert kafka.status.available is False
    assert len(producer.produced) == 1
    assert errors and "_AUTHENTICATION" in errors[-1]
    assert elapsed < 0.3
    publisher.close()


def test_invalid_event_is_logged_without_publish():
    producer = FakeProducer()
    publisher, kafka, errors = make_publisher(producer=producer)

    unknown = publisher.emit("unknown.event", run_id="run-9")
    assert unknown.status == "invalid"
    assert unknown.attempts == 0
    assert unknown.error_name == "ValueError"
    assert errors

    events = EventsService()
    event = events.make_event(
        "game.added",
        run_id="run-9",
        entity={"game_slug": "hades", "bad": {1}},
    )
    serialization = publisher.publish(event)
    assert serialization.status == "invalid"
    assert serialization.attempts == 0
    assert serialization.error_name == "TypeError"
    assert producer.produced == []
    assert kafka.status.available is True
    publisher.close()


def test_producer_init_failure_enters_unavailable_mode():
    publisher, kafka, errors = make_publisher(
        producer_error=RuntimeError("init failed"),
        health_check_interval_seconds=60.0,
    )

    result = publisher.emit("run.started", run_id="run-10")

    assert result.status == "unavailable"
    assert result.attempts == 0
    assert result.error_name == "RuntimeError"
    assert kafka.status.available is False
    assert errors and "init failed" in errors[-1]
    publisher.close()


def test_recovery_check_restores_availability_and_resumes_from_current_point():
    producer = FakeProducer(
        [
            ("timeout",),
            ("timeout",),
            ("timeout",),
            ("success", 2, 11),
        ]
    )
    publisher, kafka, _errors = make_publisher(
        producer=producer,
        delivery_timeout_seconds=0.01,
        health_check_interval_seconds=0.01,
        check_results=[False, True],
    )

    failed = publisher.emit("run.started", run_id="old", message="failed")

    assert failed.status == "unavailable"
    assert kafka.status.available is False
    assert wait_until(lambda: kafka.status.available)
    assert kafka.check_calls >= 2

    resumed = publisher.emit("run.finished", run_id="new", message="resumed")

    assert resumed.status == "delivered"
    assert resumed.attempts == 1
    assert resumed.offset == 11
    assert len(producer.produced) == 4
    _topic, kwargs = producer.produced[-1]
    assert b'"run_id": "new"' in kwargs["value"]
    assert b'"message": "resumed"' in kwargs["value"]
    publisher.close()


def test_close_stops_recovery_timer_and_flushes():
    producer = FakeProducer([("timeout",), ("timeout",), ("timeout",)])
    publisher, kafka, _errors = make_publisher(
        producer=producer,
        delivery_timeout_seconds=0.01,
        health_check_interval_seconds=0.05,
        check_results=[True],
    )

    result = publisher.emit("run.started", run_id="run-11")

    assert result.status == "unavailable"
    publisher.close()
    assert producer.flushed
    calls_after_close = kafka.check_calls
    time.sleep(0.1)
    assert kafka.check_calls == calls_after_close
