from __future__ import annotations

import time
import uuid
from dataclasses import dataclass

from confluent_kafka import Consumer

from ..clients.config import BrokerSettings, consumer_config, producer_config
from ..clients.consumer import (
    DirectFetchResult,
    KafkaConsumer,
    PollAttempt,
    direct_fetch_without_group,
)
from ..clients.errors import error_name, error_text
from ..clients.producer import DeliveryResult
from ..data.credentials import Credential
from ..data.envelope import EventEnvelope


@dataclass(frozen=True)
class AuthAttempt:
    ok: bool
    errors: list[tuple[str, str]]
    elapsed: float


class AccessSteps:
    def __init__(self, settings: BrokerSettings) -> None:
        self._settings = settings

    def authenticate(
        self,
        *,
        role: str = "producer",
        username: str | None = None,
        password: str | None = None,
        with_sasl: bool = True,
        timeout: float = 2.0,
    ) -> AuthAttempt:
        credential = self._settings.credentials.for_role(role)
        login = username or credential.username
        secret = credential.password if password is None else password
        errors: list[tuple[str, str]] = []

        def on_error(err) -> None:
            errors.append((error_name(err), error_text(err)))

        config = consumer_config(
            Credential(login, secret),
            self._settings,
            group_id=f"test-auth-{uuid.uuid4().hex[:8]}",
            with_sasl=with_sasl,
            client_id=f"auth-probe-{uuid.uuid4().hex[:6]}",
        )
        config["error_cb"] = on_error
        started = time.monotonic()
        consumer = Consumer(config)
        try:
            try:
                consumer.list_topics(timeout=timeout)
            except Exception as exc:
                errors.append((error_name(exc), error_text(exc)))
            if not errors:
                deadline = time.monotonic() + 0.5
                while time.monotonic() < deadline and not errors:
                    consumer.poll(0.1)
        finally:
            try:
                consumer.close()
            except Exception:
                pass
        elapsed = time.monotonic() - started
        return AuthAttempt(ok=not errors, errors=errors, elapsed=elapsed)

    def publish(
        self,
        *,
        role: str,
        topic: str,
        event: EventEnvelope | bytes | str,
        key: bytes | str | None = None,
        headers: list[tuple[str, bytes | str | None]] | None = None,
    ) -> DeliveryResult:
        credential = self._settings.credentials.for_role(role)
        config = producer_config(
            credential,
            self._settings,
            client_id=f"access-producer-{uuid.uuid4().hex[:6]}",
            **{"message.timeout.ms": 3000, "enable.idempotence": False},
        )
        from confluent_kafka import Producer

        producer = Producer(config)
        outcomes: list[DeliveryResult] = []

        def on_delivery(err, msg) -> None:
            if err is not None:
                outcomes.append(
                    DeliveryResult(
                        ok=False,
                        error_name=error_name(err),
                        error_text=error_text(err),
                    )
                )
            else:
                outcomes.append(
                    DeliveryResult(
                        ok=True,
                        partition=msg.partition(),
                        offset=msg.offset(),
                    )
                )

        value = event.to_bytes() if isinstance(event, EventEnvelope) else (
            event.encode("utf-8") if isinstance(event, str) else event
        )
        kwargs: dict[str, object] = {}
        if key is not None:
            kwargs["key"] = key.encode("utf-8") if isinstance(key, str) else key
        if headers is not None:
            kwargs["headers"] = headers
        try:
            producer.produce(topic, value=value, callback=on_delivery, **kwargs)
        except Exception as exc:
            return DeliveryResult(
                ok=False,
                error_name=error_name(exc),
                error_text=error_text(exc),
            )
        producer.flush(5)
        if outcomes:
            return outcomes[0]
        return DeliveryResult(
            ok=False,
            error_name="_MSG_TIMED_OUT",
            error_text="delivery callback was not called",
        )

    def attempt_read(
        self,
        *,
        role: str,
        topic: str,
        group_id: str,
        partition: int = 0,
        timeout: float = 2.0,
    ) -> PollAttempt:
        credential = self._settings.credentials.for_role(role)
        consumer = KafkaConsumer(
            credential,
            self._settings,
            group_id=group_id,
            auto_offset_reset="earliest",
        )
        try:
            return consumer.attempt_poll_error(
                topic, partition=partition, timeout=timeout
            )
        finally:
            consumer.close()

    def direct_fetch(
        self,
        *,
        role: str,
        topic: str,
        partition: int = 0,
        timeout_ms: int = 2500,
    ) -> DirectFetchResult:
        credential = self._settings.credentials.for_role(role)
        return direct_fetch_without_group(
            credential,
            self._settings,
            topic,
            partition=partition,
            timeout_ms=timeout_ms,
        )
