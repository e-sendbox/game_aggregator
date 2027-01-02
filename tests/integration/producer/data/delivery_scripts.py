from __future__ import annotations

import threading
from dataclasses import dataclass
from typing import Any

from confluent_kafka import KafkaError


def broker_error(name: str) -> KafkaError:
    return KafkaError(getattr(KafkaError, name))


@dataclass(frozen=True)
class Deliver:
    gate: threading.Event | None = None
    started: threading.Event | None = None


@dataclass(frozen=True)
class Timeout:
    pass


@dataclass(frozen=True)
class Reject:
    error: KafkaError
    gate: threading.Event | None = None
    started: threading.Event | None = None


@dataclass(frozen=True)
class Raise:
    exception: BaseException


@dataclass(frozen=True)
class ProduceCall:
    topic: str
    value: bytes | None
    key: bytes | None
    step: object


class DeliveryScript:
    def __init__(self, steps: list[object] | None = None) -> None:
        self._steps = list(steps or [])
        self._calls: list[ProduceCall] = []
        self._lock = threading.Lock()

    def next_step(self) -> object:
        with self._lock:
            if self._steps:
                return self._steps.pop(0)
            return Deliver()

    def record_call(self, call: ProduceCall) -> None:
        with self._lock:
            self._calls.append(call)

    @property
    def calls(self) -> list[ProduceCall]:
        with self._lock:
            return list(self._calls)

    @property
    def call_count(self) -> int:
        with self._lock:
            return len(self._calls)


@dataclass(frozen=True)
class CheckAvailable:
    pass


@dataclass(frozen=True)
class CheckUnavailable:
    error_name: str = "_ALL_BROKERS_DOWN"
    error_code: int = -187
    error_text: str = "Local: All broker connections are down"


@dataclass(frozen=True)
class CheckDelegate:
    pass


@dataclass(frozen=True)
class CheckRaise:
    exception: BaseException


class CheckScript:
    def __init__(
        self,
        steps: list[object] | None = None,
        *,
        default: object | None = None,
    ) -> None:
        self._steps = list(steps or [])
        self._default = default or CheckDelegate()
        self._calls: list[object] = []
        self._lock = threading.Lock()

    def next_step(self) -> object:
        with self._lock:
            step = self._steps.pop(0) if self._steps else self._default
            self._calls.append(step)
            return step

    @property
    def calls(self) -> list[Any]:
        with self._lock:
            return list(self._calls)

    @property
    def call_count(self) -> int:
        with self._lock:
            return len(self._calls)
