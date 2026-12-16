from __future__ import annotations

import threading
import time
from dataclasses import dataclass
from typing import Any, Callable

from confluent_kafka import Producer

from src.clients.kafka import KafkaClient, KafkaConfig, error_details
from src.services.events_service import EventEnvelope, EventsService

MAX_DELIVERY_ATTEMPTS = 3
_POLL_SLICE_SECONDS = 0.05

_REJECTED_ERRORS = {
    "MSG_SIZE_TOO_LARGE",
    "INVALID_MSG",
    "INVALID_MSG_SIZE",
    "TOPIC_AUTHORIZATION_FAILED",
    "UNKNOWN_TOPIC_OR_PART",
    "CLUSTER_AUTHORIZATION_FAILED",
}
_AUTHENTICATION_ERRORS = {
    "_AUTHENTICATION",
    "SASL_AUTHENTICATION_FAILED",
}


@dataclass(frozen=True)
class DeliveryResult:
    ok: bool
    status: str
    attempts: int = 0
    topic: str | None = None
    partition: int | None = None
    offset: int | None = None
    error_name: str | None = None
    error_text: str | None = None


class PublisherService:
    def __init__(
        self,
        config: KafkaConfig,
        kafka_client: KafkaClient,
        events_service: EventsService,
        error_callback: Callable[[str], None] | None = None,
    ) -> None:
        self.config = config
        self.kafka_client = kafka_client
        self.events_service = events_service
        self._error_callback = error_callback
        self._producer: Producer | None = None
        self._lock = threading.RLock()
        self._timer_lock = threading.Lock()
        self._error_lock = threading.Lock()
        self._auth_error: tuple[str, str] | None = None
        self._recovery_timer: threading.Timer | None = None
        self._closed = False

    @property
    def enabled(self) -> bool:
        return self.config.enabled

    @property
    def status(self):
        return self.kafka_client.status

    def _log_error(self, message: str) -> None:
        if self._error_callback is None:
            return
        try:
            self._error_callback(message)
        except Exception:
            pass

    def _on_kafka_error(self, err) -> None:
        if err is None:
            return
        name, _, text = error_details(err)
        if name in _AUTHENTICATION_ERRORS:
            with self._error_lock:
                if self._auth_error is None:
                    self._auth_error = (name, text)
            return
        self._log_error(f"kafka producer error: {err}")

    def _reset_auth_error(self) -> None:
        with self._error_lock:
            self._auth_error = None

    def _current_auth_error(self) -> tuple[str, str] | None:
        with self._error_lock:
            return self._auth_error

    def _enter_unavailable(self, error: object) -> None:
        self.kafka_client.status.mark_unavailable(error)
        self._schedule_recovery_check()

    def _schedule_recovery_check(self) -> None:
        if not self.config.enabled:
            return
        with self._timer_lock:
            if self._closed:
                return
            timer = self._recovery_timer
            if timer is not None and timer.is_alive():
                return
            delay = max(0.001, float(self.config.health_check_interval_seconds))
            timer = threading.Timer(delay, self._recovery_check)
            timer.daemon = True
            self._recovery_timer = timer
            timer.start()

    def _clear_recovery_timer(self) -> None:
        with self._timer_lock:
            self._recovery_timer = None

    def _recovery_check(self) -> None:
        if self._closed or not self.config.enabled:
            self._clear_recovery_timer()
            return
        try:
            result = self.kafka_client.check()
            available = (
                bool(result.available)
                if hasattr(result, "available")
                else bool(result)
            )
        except Exception as exc:
            available = False
            self._log_error(f"kafka recovery check failed: {exc}")
        if available:
            status = getattr(self.kafka_client, "status", None)
            if status is not None and not status.available:
                status.mark_available()
            self._clear_recovery_timer()
            return
        self._clear_recovery_timer()
        status = getattr(self.kafka_client, "status", None)
        if (
            not self._closed
            and self.config.enabled
            and status is not None
            and not status.available
        ):
            self._schedule_recovery_check()

    def _ensure_producer(self) -> Producer:
        if self._producer is None:
            self._producer = self.kafka_client.create_producer(
                error_cb=self._on_kafka_error
            )
        return self._producer

    def _delivery_failed(
        self,
        *,
        topic: str,
        event_type: str,
        attempt: int,
        error_name: str | None,
        error_text: str,
        unavailable: bool,
    ) -> DeliveryResult:
        if unavailable:
            self._log_error(
                "kafka delivery failed after "
                f"{attempt} attempts topic={topic} event={event_type}: "
                f"{error_name}: {error_text}"
            )
            self._enter_unavailable(error_text)
            return DeliveryResult(
                ok=False,
                status="unavailable",
                attempts=attempt,
                topic=topic,
                error_name=error_name,
                error_text=error_text,
            )
        self._log_error(
            "kafka delivery failed "
            f"topic={topic} event={event_type}: {error_name}: {error_text}"
        )
        return DeliveryResult(
            ok=False,
            status="rejected",
            attempts=attempt,
            topic=topic,
            error_name=error_name,
            error_text=error_text,
        )

    def _auth_failure(
        self,
        *,
        topic: str,
        event_type: str,
        attempt: int,
        error_name: str,
        error_text: str,
    ) -> DeliveryResult:
        self._log_error(
            "kafka delivery failed "
            f"topic={topic} event={event_type}: {error_name}: {error_text}"
        )
        self._enter_unavailable(error_text)
        return DeliveryResult(
            ok=False,
            status="unavailable",
            attempts=attempt,
            topic=topic,
            error_name=error_name,
            error_text=error_text,
        )

    def _terminal_failure(
        self,
        *,
        topic: str,
        event_type: str,
        attempt: int,
        error_name: str | None,
        error_text: str,
    ) -> DeliveryResult | None:
        if error_name in _AUTHENTICATION_ERRORS:
            return self._auth_failure(
                topic=topic,
                event_type=event_type,
                attempt=attempt,
                error_name=error_name,
                error_text=error_text,
            )
        if error_name in _REJECTED_ERRORS:
            return self._delivery_failed(
                topic=topic,
                event_type=event_type,
                attempt=attempt,
                error_name=error_name,
                error_text=error_text,
                unavailable=False,
            )
        return None

    def _publish_with_retries(
        self,
        producer: Producer,
        *,
        topic: str,
        event_type: str,
        key: bytes | None,
        payload: bytes,
    ) -> DeliveryResult:
        timeout = max(0.001, float(self.config.delivery_timeout_seconds))
        for attempt in range(1, MAX_DELIVERY_ATTEMPTS + 1):
            done = threading.Event()
            outcome: dict[str, Any] = {
                "err": None,
                "topic": topic,
                "partition": None,
                "offset": None,
            }

            def on_delivery(err, msg, _done=done, _outcome=outcome) -> None:
                if _done.is_set():
                    return
                _outcome["err"] = err
                if err is None and msg is not None:
                    try:
                        _outcome["topic"] = msg.topic()
                        _outcome["partition"] = msg.partition()
                        _outcome["offset"] = msg.offset()
                    except Exception:
                        pass
                _done.set()

            try:
                producer.produce(
                    topic,
                    value=payload,
                    key=key,
                    callback=on_delivery,
                )
                producer.poll(0)
            except Exception as exc:
                name, _, text = error_details(exc)
                terminal = self._terminal_failure(
                    topic=topic,
                    event_type=event_type,
                    attempt=attempt,
                    error_name=name,
                    error_text=text,
                )
                if terminal is not None:
                    return terminal
                if attempt < MAX_DELIVERY_ATTEMPTS:
                    continue
                return self._delivery_failed(
                    topic=topic,
                    event_type=event_type,
                    attempt=attempt,
                    error_name=name,
                    error_text=text,
                    unavailable=True,
                )

            auth_error = self._current_auth_error()
            if auth_error is not None:
                name, text = auth_error
                return self._auth_failure(
                    topic=topic,
                    event_type=event_type,
                    attempt=attempt,
                    error_name=name,
                    error_text=text,
                )

            deadline = time.monotonic() + timeout
            poll_exc: Exception | None = None
            while not done.is_set():
                auth_error = self._current_auth_error()
                if auth_error is not None:
                    break
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                try:
                    producer.poll(min(remaining, _POLL_SLICE_SECONDS))
                except Exception as exc:
                    poll_exc = exc
                    break

            auth_error = self._current_auth_error()
            if auth_error is not None:
                name, text = auth_error
                return self._auth_failure(
                    topic=topic,
                    event_type=event_type,
                    attempt=attempt,
                    error_name=name,
                    error_text=text,
                )

            if not done.is_set():
                if poll_exc is not None:
                    name, _, text = error_details(poll_exc)
                    terminal = self._terminal_failure(
                        topic=topic,
                        event_type=event_type,
                        attempt=attempt,
                        error_name=name,
                        error_text=text,
                    )
                    if terminal is not None:
                        return terminal
                else:
                    name = "_MSG_TIMED_OUT"
                    text = (
                        "delivery confirmation timeout after "
                        f"{self.config.delivery_timeout_seconds:g}s"
                    )
                if attempt < MAX_DELIVERY_ATTEMPTS:
                    continue
                return self._delivery_failed(
                    topic=topic,
                    event_type=event_type,
                    attempt=attempt,
                    error_name=name,
                    error_text=text,
                    unavailable=True,
                )

            err = outcome["err"]
            if err is None:
                return DeliveryResult(
                    ok=True,
                    status="delivered",
                    attempts=attempt,
                    topic=outcome["topic"],
                    partition=outcome["partition"],
                    offset=outcome["offset"],
                )

            name, _, text = error_details(err)
            terminal = self._terminal_failure(
                topic=topic,
                event_type=event_type,
                attempt=attempt,
                error_name=name,
                error_text=text,
            )
            if terminal is not None:
                return terminal
            if attempt < MAX_DELIVERY_ATTEMPTS:
                continue
            return self._delivery_failed(
                topic=topic,
                event_type=event_type,
                attempt=attempt,
                error_name=name,
                error_text=text,
                unavailable=True,
            )
        return DeliveryResult(
            ok=False,
            status="unavailable",
            attempts=MAX_DELIVERY_ATTEMPTS,
            topic=topic,
        )

    def publish(self, event: EventEnvelope) -> DeliveryResult:
        try:
            topic = self.events_service.topic_for(event.event_type)
            key = self.events_service.key_for(event)
            payload = event.to_bytes()
            key_bytes = key.encode("utf-8") if key else None
        except Exception as exc:
            name, _, text = error_details(exc)
            self._log_error(
                f"kafka event build failed ({event.event_type}): {text}"
            )
            return DeliveryResult(
                ok=False,
                status="invalid",
                error_name=name,
                error_text=text,
            )

        if not self.config.enabled:
            return DeliveryResult(
                ok=False,
                status="disabled",
                topic=topic,
            )

        with self._lock:
            if not self.kafka_client.status.available:
                self._schedule_recovery_check()
                return DeliveryResult(
                    ok=False,
                    status="unavailable",
                    topic=topic,
                    error_name="BROKER_UNAVAILABLE",
                    error_text="broker is unavailable",
                )
            self._reset_auth_error()
            try:
                producer = self._ensure_producer()
            except Exception as exc:
                name, _, text = error_details(exc)
                self._log_error(f"kafka producer init failed: {text}")
                self._enter_unavailable(text)
                return DeliveryResult(
                    ok=False,
                    status="unavailable",
                    topic=topic,
                    error_name=name,
                    error_text=text,
                )
            return self._publish_with_retries(
                producer,
                topic=topic,
                event_type=event.event_type,
                key=key_bytes,
                payload=payload,
            )

    def emit(
        self,
        event_type: str,
        *,
        run_id: str,
        stage: str = "system",
        level: str = "info",
        status: str = "success",
        message: str = "",
        entity: dict[str, Any] | None = None,
        metrics: dict[str, Any] | None = None,
        error: dict[str, Any] | None = None,
        data: dict[str, Any] | None = None,
        research_id: int | None = None,
    ) -> DeliveryResult:
        try:
            event = self.events_service.make_event(
                event_type,
                run_id=run_id,
                stage=stage,
                level=level,
                status=status,
                message=message,
                entity=entity,
                metrics=metrics,
                error=error,
                data=data,
                research_id=research_id,
            )
        except Exception as exc:
            name, _, text = error_details(exc)
            self._log_error(f"kafka event build failed ({event_type}): {text}")
            return DeliveryResult(
                ok=False,
                status="invalid",
                error_name=name,
                error_text=text,
            )
        return self.publish(event)

    def flush(self, timeout: float = 5.0) -> None:
        with self._lock:
            producer = self._producer
            if producer is None:
                return
            try:
                producer.flush(timeout)
            except Exception:
                pass

    def close(self) -> None:
        with self._timer_lock:
            self._closed = True
            timer = self._recovery_timer
            self._recovery_timer = None
        if timer is not None:
            timer.cancel()
        self.flush()
        with self._lock:
            self._producer = None
