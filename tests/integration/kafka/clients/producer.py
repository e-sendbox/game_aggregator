from __future__ import annotations

from dataclasses import dataclass
from typing import Iterable

from confluent_kafka import KafkaError, Producer

from .errors import KafkaFailure, failure_from_error, failure_from_exception


@dataclass
class Delivery:
    ok: bool = False
    topic: str | None = None
    partition: int | None = None
    offset: int | None = None
    failure: KafkaFailure | None = None

    @property
    def error_name(self) -> str | None:
        return self.failure.name if self.failure else None

    @property
    def error_code(self) -> int | None:
        return self.failure.code if self.failure else None

    @property
    def error_text(self) -> str | None:
        return self.failure.text if self.failure else None


@dataclass(frozen=True)
class MessageSpec:
    topic: str
    value: bytes
    key: bytes | str | None = None
    headers: list[tuple[str, bytes | str | None]] | None = None
    partition: int | None = None


def _normalize_key(key: bytes | str | None) -> bytes | None:
    if key is None or isinstance(key, bytes):
        return key
    return key.encode("utf-8")


def _normalize_headers(
    headers: Iterable[tuple[str, bytes | str | None]] | None,
) -> list[tuple[str, bytes | None]] | None:
    if headers is None:
        return None
    result: list[tuple[str, bytes | None]] = []
    for name, value in headers:
        if isinstance(value, str):
            value = value.encode("utf-8")
        result.append((name, value))
    return result


class KafkaProducerClient:
    def __init__(self, config: dict) -> None:
        self._producer = Producer(config)

    def send(self, message: MessageSpec, timeout: float = 10.0) -> Delivery:
        return self.send_many([message], timeout=timeout)[0]

    def send_many(
        self,
        messages: Iterable[MessageSpec],
        timeout: float = 10.0,
    ) -> list[Delivery]:
        results: list[Delivery] = []
        for message in messages:
            result = Delivery(topic=message.topic, partition=message.partition)

            def on_delivery(err, msg, result=result) -> None:
                if err is not None:
                    result.ok = False
                    result.failure = failure_from_error(err)
                    return
                result.ok = True
                result.topic = msg.topic()
                result.partition = msg.partition()
                result.offset = msg.offset()

            kwargs = {
                "topic": message.topic,
                "value": message.value,
                "key": _normalize_key(message.key),
                "headers": _normalize_headers(message.headers),
                "on_delivery": on_delivery,
            }
            if message.partition is not None:
                kwargs["partition"] = message.partition
            try:
                self._producer.produce(**kwargs)
            except Exception as exc:
                result.ok = False
                result.failure = failure_from_exception(exc)
            results.append(result)
            self._producer.poll(0)

        remaining = self._producer.flush(timeout)
        for result in results:
            if not result.ok and result.failure is None:
                result.failure = KafkaFailure(
                    code=KafkaError._MSG_TIMED_OUT,
                    name="MESSAGE_TIMED_OUT",
                    text=f"{remaining} message(s) not delivered",
                )
        return results

    def flush(self, timeout: float = 10.0) -> int:
        return self._producer.flush(timeout)

    def close(self) -> None:
        self._producer.flush(5.0)
