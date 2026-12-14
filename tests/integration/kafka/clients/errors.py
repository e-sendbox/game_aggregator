from __future__ import annotations

from dataclasses import dataclass

from confluent_kafka import KafkaError, KafkaException

_ERROR_NAMES = {
    KafkaError._AUTHENTICATION: "SASL_AUTHENTICATION_FAILED",
    KafkaError.TOPIC_AUTHORIZATION_FAILED: "TOPIC_AUTHORIZATION_FAILED",
    KafkaError.GROUP_AUTHORIZATION_FAILED: "GROUP_AUTHORIZATION_FAILED",
    KafkaError.UNKNOWN_TOPIC_OR_PART: "UNKNOWN_TOPIC_OR_PARTITION",
    KafkaError.TOPIC_ALREADY_EXISTS: "TOPIC_ALREADY_EXISTS",
    KafkaError.GROUP_ID_NOT_FOUND: "GROUP_ID_NOT_FOUND",
    KafkaError._TIMED_OUT: "TIMED_OUT",
    KafkaError._TRANSPORT: "TRANSPORT_ERROR",
    KafkaError._ALL_BROKERS_DOWN: "ALL_BROKERS_DOWN",
    KafkaError._MSG_TIMED_OUT: "MESSAGE_TIMED_OUT",
    KafkaError._NO_OFFSET: "NO_OFFSET",
    KafkaError.OFFSET_OUT_OF_RANGE: "OFFSET_OUT_OF_RANGE",
    KafkaError._PARTITION_EOF: "PARTITION_EOF",
}


@dataclass(frozen=True)
class KafkaFailure:
    code: int | None
    name: str
    text: str

    @property
    def is_auth(self) -> bool:
        return self.name == "SASL_AUTHENTICATION_FAILED"

    @property
    def is_topic_denied(self) -> bool:
        return self.name == "TOPIC_AUTHORIZATION_FAILED"

    @property
    def is_group_denied(self) -> bool:
        return self.name == "GROUP_AUTHORIZATION_FAILED"


def error_name(code: int | None) -> str:
    if code is None:
        return "UNKNOWN"
    return _ERROR_NAMES.get(code, f"KAFKA_ERROR_{code}")


def failure_from_error(error: KafkaError | None) -> KafkaFailure | None:
    if error is None:
        return None
    code = error.code()
    return KafkaFailure(code=code, name=error_name(code), text=str(error))


def failure_from_exception(exc: BaseException) -> KafkaFailure:
    if isinstance(exc, KafkaException) and exc.args:
        first = exc.args[0]
        if isinstance(first, KafkaError):
            return failure_from_error(first) or KafkaFailure(
                code=None, name="UNKNOWN", text=str(exc)
            )
    if isinstance(exc, KafkaError):
        return failure_from_error(exc) or KafkaFailure(
            code=None, name="UNKNOWN", text=str(exc)
        )
    return KafkaFailure(code=None, name=type(exc).__name__, text=str(exc))


class KafkaClientError(Exception):
    def __init__(self, failure: KafkaFailure) -> None:
        super().__init__(failure.text)
        self.failure = failure

    @property
    def code(self) -> int | None:
        return self.failure.code

    @property
    def name(self) -> str:
        return self.failure.name
