from __future__ import annotations

import time
from dataclasses import dataclass

from confluent_kafka import (
    OFFSET_INVALID,
    Consumer,
    KafkaError,
    KafkaException,
    TopicPartition,
)

from ..data.credentials import Credential
from ..data.envelope import EventEnvelope
from .config import BrokerSettings, consumer_config
from .errors import (
    KafkaOperationError,
    error_name,
    error_text,
    operation_error,
)


@dataclass(frozen=True)
class ConsumedMessage:
    topic: str
    partition: int
    offset: int
    key: bytes | None
    value: bytes
    headers: list[tuple[str, bytes | None]]
    timestamp: tuple[int, int]

    def event(self) -> EventEnvelope:
        return EventEnvelope.from_bytes(self.value)


@dataclass(frozen=True)
class PollAttempt:
    error_name: str | None
    messages: list[ConsumedMessage]
    elapsed: float
    errors: list[tuple[str, str]]


@dataclass(frozen=True)
class DirectFetchResult:
    error_name: str | None
    messages_count: int
    elapsed: float


class KafkaConsumer:
    def __init__(
        self,
        credential: Credential,
        settings: BrokerSettings,
        *,
        group_id: str,
        auto_offset_reset: str = "earliest",
        with_sasl: bool = True,
        **overrides: object,
    ) -> None:
        self._consumer = Consumer(
            consumer_config(
                credential,
                settings,
                group_id=group_id,
                auto_offset_reset=auto_offset_reset,
                with_sasl=with_sasl,
                **overrides,
            )
        )
        self.group_id = group_id

    def _to_message(self, msg) -> ConsumedMessage:
        return ConsumedMessage(
            topic=msg.topic(),
            partition=msg.partition(),
            offset=msg.offset(),
            key=msg.key(),
            value=msg.value() or b"",
            headers=list(msg.headers() or []),
            timestamp=msg.timestamp(),
        )

    def assign_all(
        self,
        topic: str,
        *,
        partitions: list[int] | None = None,
        offsets: dict[int, int] | None = None,
    ) -> list[int]:
        if partitions is None:
            try:
                metadata = self._consumer.list_topics(topic=topic, timeout=5)
            except KafkaException as exc:
                raise operation_error(exc) from exc
            topic_metadata = metadata.topics.get(topic)
            if topic_metadata is None:
                raise KafkaOperationError("_UNKNOWN_TOPIC", f"topic not found: {topic}")
            if topic_metadata.error is not None:
                raise KafkaOperationError(
                    error_name(topic_metadata.error), error_text(topic_metadata.error)
                )
            partitions = sorted(topic_metadata.partitions.keys())
        topic_partitions = []
        for partition in partitions:
            offset = offsets.get(partition, OFFSET_INVALID) if offsets else OFFSET_INVALID
            topic_partitions.append(TopicPartition(topic, partition, offset))
        self._consumer.assign(topic_partitions)
        return partitions

    def assign_offset(self, topic: str, partition: int, offset: int) -> None:
        self._consumer.assign([TopicPartition(topic, partition, offset)])

    def read_messages(
        self,
        *,
        max_messages: int | None = None,
        timeout: float = 5.0,
        idle_timeout: float = 0.5,
    ) -> list[ConsumedMessage]:
        messages: list[ConsumedMessage] = []
        deadline = time.monotonic() + timeout
        last_activity = time.monotonic()
        while time.monotonic() < deadline:
            if max_messages is not None and len(messages) >= max_messages:
                break
            msg = self._consumer.poll(0.1)
            if msg is None:
                if time.monotonic() - last_activity >= idle_timeout:
                    if max_messages is None or messages:
                        break
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                raise KafkaOperationError(
                    error_name(msg.error()), error_text(msg.error())
                )
            messages.append(self._to_message(msg))
            last_activity = time.monotonic()
        return messages

    def read_from_offset(
        self,
        topic: str,
        partition: int,
        offset: int,
        *,
        max_messages: int | None = None,
        timeout: float = 5.0,
    ) -> list[ConsumedMessage]:
        self.assign_offset(topic, partition, offset)
        return self.read_messages(max_messages=max_messages, timeout=timeout)

    def commit(self, messages: list[ConsumedMessage]) -> dict[int, int]:
        if not messages:
            return {}
        topic = messages[0].topic
        offsets: dict[int, int] = {}
        for message in messages:
            offsets[message.partition] = max(
                offsets.get(message.partition, 0), message.offset + 1
            )
        return self.commit_offsets(topic, offsets)

    def commit_offsets(self, topic: str, offsets: dict[int, int]) -> dict[int, int]:
        topic_partitions = [
            TopicPartition(topic, partition, offset)
            for partition, offset in sorted(offsets.items())
        ]
        try:
            result = self._consumer.commit(
                offsets=topic_partitions, asynchronous=False
            )
        except KafkaException as exc:
            raise operation_error(exc) from exc
        for tp in result or []:
            if tp.error is not None:
                raise KafkaOperationError(
                    error_name(tp.error), error_text(tp.error)
                )
        return dict(offsets)

    def attempt_poll_error(
        self, topic: str, *, partition: int = 0, timeout: float = 2.0
    ) -> PollAttempt:
        del partition
        started = time.monotonic()
        errors: list[tuple[str, str]] = []
        messages: list[ConsumedMessage] = []
        self._consumer.subscribe([topic])
        deadline = started + timeout
        try:
            while time.monotonic() < deadline:
                msg = self._consumer.poll(0.2)
                if msg is None:
                    continue
                if msg.error():
                    errors.append((error_name(msg.error()), error_text(msg.error())))
                    return PollAttempt(
                        error_name=errors[0][0],
                        messages=messages,
                        elapsed=time.monotonic() - started,
                        errors=errors,
                    )
                messages.append(self._to_message(msg))
                return PollAttempt(
                    error_name=None,
                    messages=messages,
                    elapsed=time.monotonic() - started,
                    errors=errors,
                )
        except Exception as exc:
            name = error_name(exc)
            errors.append((name, error_text(exc)))
            return PollAttempt(
                error_name=name,
                messages=messages,
                elapsed=time.monotonic() - started,
                errors=errors,
            )
        return PollAttempt(
            error_name=None,
            messages=messages,
            elapsed=time.monotonic() - started,
            errors=errors,
        )

    def close(self) -> None:
        try:
            self._consumer.close()
        except Exception:
            pass


def direct_fetch_without_group(
    credential: Credential,
    settings: BrokerSettings,
    topic: str,
    *,
    partition: int = 0,
    timeout_ms: int = 2500,
) -> DirectFetchResult:
    from kafka import KafkaConsumer as PythonConsumer
    from kafka import TopicPartition as PythonTopicPartition

    started = time.monotonic()
    consumer = None
    try:
        consumer = PythonConsumer(
            bootstrap_servers=[settings.bootstrap_servers],
            security_protocol="SASL_PLAINTEXT",
            sasl_mechanism="SCRAM-SHA-256",
            sasl_plain_username=credential.username,
            sasl_plain_password=credential.password,
            group_id=None,
            enable_auto_commit=False,
            request_timeout_ms=timeout_ms,
            consumer_timeout_ms=timeout_ms,
        )
        consumer.assign([PythonTopicPartition(topic, partition)])
        records = consumer.poll(timeout_ms=timeout_ms)
        if records is None:
            count = 0
        elif isinstance(records, dict):
            count = sum(len(items) for items in records.values())
        else:
            count = 1
        return DirectFetchResult(
            error_name=None,
            messages_count=count,
            elapsed=time.monotonic() - started,
        )
    except Exception as exc:
        return DirectFetchResult(
            error_name=error_name(exc),
            messages_count=0,
            elapsed=time.monotonic() - started,
        )
    finally:
        if consumer is not None:
            try:
                consumer.close()
            except Exception:
                pass


__all__ = [
    "ConsumedMessage",
    "DirectFetchResult",
    "KafkaConsumer",
    "PollAttempt",
    "direct_fetch_without_group",
]
