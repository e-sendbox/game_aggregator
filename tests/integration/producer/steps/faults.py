from __future__ import annotations

import time
from typing import Callable

from src.clients.kafka import KafkaCheckResult

from ..clients.kafka_client import FaultKafkaClient
from ..data.delivery_scripts import ProduceCall


class FaultSteps:
    def __init__(self, kafka_client: FaultKafkaClient) -> None:
        self._client = kafka_client

    @property
    def produce_calls(self) -> list[ProduceCall]:
        return self._client.delivery_script.calls

    @property
    def produce_call_count(self) -> int:
        return self._client.delivery_script.call_count

    @property
    def check_calls(self) -> list[object]:
        return self._client.check_script.calls

    @property
    def check_call_count(self) -> int:
        return self._client.check_script.call_count

    @property
    def check_results(self) -> list[KafkaCheckResult]:
        return self._client.check_history

    @property
    def flush_call_count(self) -> int:
        return self._client.flush_call_count

    @property
    def flush_calls(self) -> list[float]:
        return self._client.flush_calls

    def wait_until(
        self,
        predicate: Callable[[], bool],
        *,
        timeout: float = 1.0,
        interval: float = 0.01,
    ) -> bool:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if predicate():
                return True
            time.sleep(interval)
        return predicate()

    def wait_for_status(self, available: bool, *, timeout: float = 1.0) -> bool:
        return self.wait_until(
            lambda: self._client.status.available is available,
            timeout=timeout,
        )

    def wait_for_checks(self, minimum: int, *, timeout: float = 1.0) -> bool:
        return self.wait_until(
            lambda: self.check_call_count >= minimum,
            timeout=timeout,
        )

    def wait_for_check_results(
        self,
        minimum: int,
        *,
        timeout: float = 1.0,
    ) -> bool:
        return self.wait_until(
            lambda: len(self.check_results) >= minimum,
            timeout=timeout,
        )
