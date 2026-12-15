from __future__ import annotations

from dataclasses import dataclass

from confluent_kafka import Producer

from ..data.credentials import Credential
from ..data.envelope import EventEnvelope
from .config import BrokerSettings, producer_config
from .errors import error_name, error_text


@dataclass(frozen=True)
class DeliveryResult:
    ok: bool
    partition: int | None = None
    offset: int | None = None
    error_name: str | None = None
    error_text: str | None = None


class KafkaProducer:
    def __init__(
        self,
        credential: Credential,
        settings: BrokerSettings,
        **overrides: object,
    ) -> None:
        self._producer = Producer(
            producer_config(credential, settings, **overrides)
        )

    def _value_bytes(self, event: EventEnvelope | bytes | str) -> bytes:
        if isinstance(event, EventEnvelope):
            return event.to_bytes()
        if isinstance(event, str):
            return event.encode("utf-8")
        if isinstance(event, bytes):
            return event
        raise TypeError(f"unsupported event value: {type(event).__name__}")

    def _headers(
        self,
        headers: list[tuple[str, bytes | str | None]] | None,
    ) -> list[tuple[str, bytes | None]] | None:
        if headers is None:
            return None
        normalized: list[tuple[str, bytes | None]] = []
        for name, value in headers:
            if isinstance(value, str):
                value = value.encode("utf-8")
            normalized.append((name, value))
        return normalized

    def _key(self, key: bytes | str | None) -> bytes | None:
        if isinstance(key, str):
            return key.encode("utf-8")
        return key

    def publish(
        self,
        topic: str,
        event: EventEnvelope | bytes | str,
        *,
        key: bytes | str | None = None,
        headers: list[tuple[str, bytes | str | None]] | None = None,
        partition: int | None = None,
        timeout: float = 10.0,
    ) -> DeliveryResult:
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

        kwargs: dict[str, object] = {}
        key_bytes = self._key(key)
        if key_bytes is not None:
            kwargs["key"] = key_bytes
        header_values = self._headers(headers)
        if header_values is not None:
            kwargs["headers"] = header_values
        if partition is not None:
            kwargs["partition"] = partition

        try:
            self._producer.produce(
                topic,
                value=self._value_bytes(event),
                callback=on_delivery,
                **kwargs,
            )
        except Exception as exc:
            return DeliveryResult(
                ok=False,
                error_name=error_name(exc),
                error_text=error_text(exc),
            )
        self._producer.flush(timeout)
        if outcomes:
            return outcomes[0]
        return DeliveryResult(
            ok=False,
            error_name="_MSG_TIMED_OUT",
            error_text="delivery callback was not called",
        )

    def publish_many(
        self,
        topic: str,
        events: list[EventEnvelope | bytes | str],
        *,
        keys: list[bytes | str | None] | None = None,
        headers: list[tuple[str, bytes | str | None]] | None = None,
        partitions: list[int | None] | None = None,
        timeout: float = 15.0,
    ) -> list[DeliveryResult]:
        outcomes: list[DeliveryResult | None] = [None] * len(events)

        for index, event in enumerate(events):
            def on_delivery(err, msg, slot: int = index) -> None:
                if err is not None:
                    outcomes[slot] = DeliveryResult(
                        ok=False,
                        error_name=error_name(err),
                        error_text=error_text(err),
                    )
                else:
                    outcomes[slot] = DeliveryResult(
                        ok=True,
                        partition=msg.partition(),
                        offset=msg.offset(),
                    )

            kwargs: dict[str, object] = {}
            key_bytes = self._key(keys[index] if keys is not None else None)
            if key_bytes is not None:
                kwargs["key"] = key_bytes
            header_values = self._headers(headers)
            if header_values is not None:
                kwargs["headers"] = header_values
            partition = partitions[index] if partitions is not None else None
            if partition is not None:
                kwargs["partition"] = partition
            try:
                self._producer.produce(
                    topic,
                    value=self._value_bytes(event),
                    callback=on_delivery,
                    **kwargs,
                )
            except Exception as exc:
                outcomes[index] = DeliveryResult(
                    ok=False,
                    error_name=error_name(exc),
                    error_text=error_text(exc),
                )

        self._producer.flush(timeout)
        return [
            outcome
            if outcome is not None
            else DeliveryResult(
                ok=False,
                error_name="_MSG_TIMED_OUT",
                error_text="delivery callback was not called",
            )
            for outcome in outcomes
        ]

    def close(self) -> None:
        try:
            self._producer.flush(5)
        except Exception:
            pass
