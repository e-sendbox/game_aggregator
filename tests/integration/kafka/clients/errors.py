from __future__ import annotations

from confluent_kafka import KafkaError, KafkaException

SASL_AUTHENTICATION_FAILED = "SASL_AUTHENTICATION_FAILED"

KAFKA_PYTHON_ERROR_NAMES = {
    "TopicAuthorizationFailedError": "TOPIC_AUTHORIZATION_FAILED",
    "GroupAuthorizationFailedError": "GROUP_AUTHORIZATION_FAILED",
    "AuthenticationFailedError": SASL_AUTHENTICATION_FAILED,
    "KafkaTimeoutError": "_TIMED_OUT",
    "UnknownTopicOrPartitionError": "_UNKNOWN_TOPIC_OR_PART",
}


class KafkaOperationError(RuntimeError):
    def __init__(self, name: str, message: str) -> None:
        self.name = name
        self.message = message
        super().__init__(f"{name}: {message}")


def _normalize_kafka_error_name(name: str) -> str:
    if name == "_AUTHENTICATION":
        return SASL_AUTHENTICATION_FAILED
    return name


def error_name(value: object) -> str:
    if isinstance(value, KafkaError):
        return _normalize_kafka_error_name(value.name())
    if isinstance(value, KafkaException):
        if value.args and isinstance(value.args[0], KafkaError):
            return _normalize_kafka_error_name(value.args[0].name())
        return type(value).__name__
    if isinstance(value, BaseException):
        return KAFKA_PYTHON_ERROR_NAMES.get(type(value).__name__, type(value).__name__)
    return str(value)


def error_text(value: object) -> str:
    if isinstance(value, KafkaException) and value.args and isinstance(value.args[0], KafkaError):
        return str(value.args[0])
    return str(value)


def operation_error(exc: BaseException) -> KafkaOperationError:
    return KafkaOperationError(error_name(exc), error_text(exc))
