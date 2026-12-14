from __future__ import annotations

import time
from dataclasses import dataclass, field

from confluent_kafka import Producer

from ..clients.admin import KafkaAdminClient
from ..clients.config import KafkaConnection
from ..clients.consumer import ConsumedMessage, KafkaConsumerClient
from ..clients.errors import (
    KafkaClientError,
    KafkaFailure,
    failure_from_error,
    failure_from_exception,
)
from ..clients.producer import Delivery, KafkaProducerClient, MessageSpec
from ..data.credentials import Credentials
from ..data.envelope import EventEnvelope


@dataclass
class OperationResult:
    ok: bool = False
    failure: KafkaFailure | None = None
    messages: list[ConsumedMessage] = field(default_factory=list)
    delivery: Delivery | None = None
    topics: set[str] = field(default_factory=set)
    elapsed: float = 0.0

    @property
    def error_name(self) -> str | None:
        return self.failure.name if self.failure else None

    @property
    def error_code(self) -> int | None:
        return self.failure.code if self.failure else None


class AccessSteps:
    def __init__(self, connection: KafkaConnection) -> None:
        self.connection = connection

    def admin(self, credentials: Credentials | None) -> KafkaAdminClient:
        return KafkaAdminClient(self.connection.admin_config(credentials))

    def producer(self, credentials: Credentials | None) -> KafkaProducerClient:
        return KafkaProducerClient(self.connection.producer_config(credentials))

    def consumer(
        self,
        credentials: Credentials | None,
        group: str,
        auto_offset_reset: str = "earliest",
    ) -> KafkaConsumerClient:
        return KafkaConsumerClient(
            self.connection.consumer_config(
                credentials,
                group,
                auto_offset_reset=auto_offset_reset,
            )
        )

    def attempt_authenticate(
        self,
        credentials: Credentials | None,
        timeout: float = 5.0,
    ) -> OperationResult:
        """Проверить SASL отдельно: librdkafka отдаёт auth-ошибку через error_cb."""
        started = time.monotonic()
        failures: list[KafkaFailure] = []

        def on_error(error) -> None:
            failure = failure_from_error(error)
            if failure is not None:
                failures.append(failure)

        config = self.connection.producer_config(
            credentials,
            **{
                "socket.timeout.ms": 1000,
                "request.timeout.ms": 1000,
                "message.timeout.ms": 2000,
                "reconnect.backoff.ms": 100,
                "reconnect.backoff.max.ms": 500,
                "log_level": 0,
                "error_cb": on_error,
            },
        )
        producer = Producer(config)
        try:
            producer.produce("test.auth-probe", value=b"x")
        except Exception as exc:
            failures.append(failure_from_exception(exc))
        producer.flush(timeout)
        producer.poll(0)

        failure = next((item for item in failures if item.is_auth), None)
        if failure is None:
            failure = failures[-1] if failures else KafkaFailure(
                code=None,
                name="NO_AUTH_ERROR",
                text="librdkafka did not report an authentication error",
            )
        result = OperationResult(ok=False, failure=failure)
        result.elapsed = time.monotonic() - started
        return result

    def attempt_admin(
        self,
        credentials: Credentials | None,
        timeout: float = 5.0,
    ) -> OperationResult:
        started = time.monotonic()
        result = OperationResult()
        try:
            result.topics = self.admin(credentials).list_topics(timeout=timeout)
            result.ok = True
        except Exception as exc:
            result.failure = (
                exc.failure if isinstance(exc, KafkaClientError)
                else failure_from_exception(exc)
            )
        result.elapsed = time.monotonic() - started
        return result

    def attempt_publish(
        self,
        credentials: Credentials | None,
        topic: str,
        event: EventEnvelope,
        *,
        key: bytes | str | None = None,
        headers: list[tuple[str, bytes | str | None]] | None = None,
        partition: int | None = None,
        timeout: float = 10.0,
    ) -> OperationResult:
        started = time.monotonic()
        producer = KafkaProducerClient(
            self.connection.producer_config(
                credentials,
                **{
                    "enable.idempotence": False,
                    "message.timeout.ms": 5000,
                },
            )
        )
        result = OperationResult()
        try:
            delivery = producer.send(
                MessageSpec(
                    topic=topic,
                    value=event.to_bytes(),
                    key=key,
                    headers=headers,
                    partition=partition,
                ),
                timeout=timeout,
            )
            result.delivery = delivery
            result.ok = delivery.ok
            result.failure = delivery.failure
        except Exception as exc:
            result.failure = (
                exc.failure if isinstance(exc, KafkaClientError)
                else failure_from_exception(exc)
            )
        finally:
            producer.close()
        result.elapsed = time.monotonic() - started
        return result

    def attempt_read(
        self,
        credentials: Credentials | None,
        topic: str,
        partitions: list[int],
        group: str,
        timeout: float = 5.0,
    ) -> OperationResult:
        started = time.monotonic()
        consumer = self.consumer(credentials, group)
        result = OperationResult()
        try:
            consumer.assign(topic, partitions)
            # OffsetFetch проверяет READ ACL и не требует наличия сообщений в топике.
            consumer.committed(topic, partitions)
            result.messages = consumer.poll_many(
                limit=1,
                timeout=timeout,
                idle_timeout=min(0.5, timeout / 2),
            )
            result.ok = True
        except Exception as exc:
            result.failure = (
                exc.failure if isinstance(exc, KafkaClientError)
                else failure_from_exception(exc)
            )
        finally:
            consumer.close()
        result.elapsed = time.monotonic() - started
        return result

    def attempt_read_without_group(
        self,
        credentials: Credentials | None,
        topic: str,
        partitions: list[int],
        timeout: float = 5.0,
    ) -> OperationResult:
        """Fetch без consumer group: проверяем READ ACL, не задевая group ACL."""
        from kafka import KafkaConsumer as PyKafkaConsumer
        from kafka import TopicPartition as PyTopicPartition

        started = time.monotonic()
        result = OperationResult()
        config = {
            "bootstrap_servers": self.connection.bootstrap_servers,
            "group_id": None,
            "enable_auto_commit": False,
            "auto_offset_reset": "earliest",
            "request_timeout_ms": int(timeout * 1000),
            "consumer_timeout_ms": int(timeout * 1000),
        }
        if credentials is None:
            config["security_protocol"] = "PLAINTEXT"
        else:
            config.update(
                {
                    "security_protocol": self.connection.security_protocol,
                    "sasl_mechanism": self.connection.sasl_mechanism,
                    "sasl_plain_username": credentials.username,
                    "sasl_plain_password": credentials.password,
                }
            )
        consumer = None
        try:
            consumer = PyKafkaConsumer(**config)
            assignments = [PyTopicPartition(topic, partition) for partition in partitions]
            consumer.assign(assignments)
            for assignment in assignments:
                consumer.seek(assignment, 0)
            consumer.poll(timeout_ms=int(timeout * 1000), max_records=1)
            result.ok = True
        except Exception as exc:
            name = type(exc).__name__
            mapping = {
                "TopicAuthorizationFailedError": "TOPIC_AUTHORIZATION_FAILED",
                "GroupAuthorizationFailedError": "GROUP_AUTHORIZATION_FAILED",
                "AuthenticationFailedError": "SASL_AUTHENTICATION_FAILED",
            }
            if name in mapping:
                result.failure = KafkaFailure(
                    code=getattr(exc, "errno", None),
                    name=mapping[name],
                    text=str(exc),
                )
            else:
                result.failure = failure_from_exception(exc)
        finally:
            if consumer is not None:
                try:
                    consumer.close()
                except Exception:
                    pass
        result.elapsed = time.monotonic() - started
        return result

    def attempt_subscribe_commit(
        self,
        credentials: Credentials | None,
        topic: str,
        group: str,
        timeout: float = 5.0,
    ) -> OperationResult:
        started = time.monotonic()
        consumer = self.consumer(credentials, group)
        result = OperationResult()
        try:
            consumer.subscribe([topic])
            result.messages = consumer.poll_many(
                limit=1,
                timeout=timeout,
                idle_timeout=min(0.5, timeout / 2),
            )
            if result.messages:
                consumer.commit()
            result.ok = True
        except Exception as exc:
            result.failure = (
                exc.failure if isinstance(exc, KafkaClientError)
                else failure_from_exception(exc)
            )
        finally:
            consumer.close()
        result.elapsed = time.monotonic() - started
        return result
