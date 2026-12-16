from __future__ import annotations

import threading
from typing import Any, Mapping

from src.clients.kafka import KafkaCheckResult, KafkaClient, KafkaConfig
from ..data.delivery_scripts import (
    CheckAvailable,
    CheckDelegate,
    CheckRaise,
    CheckScript,
    CheckUnavailable,
    DeliveryScript,
)
from .producer import ScriptedProducer


class FaultKafkaClient:
    def __init__(
        self,
        config: KafkaConfig,
        *,
        delivery_script: DeliveryScript | None = None,
        check_script: CheckScript | None = None,
        init_error: BaseException | None = None,
        producer_config_overrides: Mapping[str, Any] | None = None,
    ) -> None:
        self.config = config
        self._real = KafkaClient(config)
        self.status = self._real.status
        self.delivery_script = delivery_script or DeliveryScript()
        self.check_script = check_script or CheckScript()
        self.init_error = init_error
        self.producer_config_overrides = dict(producer_config_overrides or {})
        self._producers: list[ScriptedProducer] = []
        self._check_history: list[KafkaCheckResult] = []
        self._history_lock = threading.Lock()

    def create_producer(self, **overrides):
        if self.init_error is not None:
            raise self.init_error
        if self.producer_config_overrides:
            merged = dict(overrides)
            merged.update(self.producer_config_overrides)
            return self._real.create_producer(**merged)
        producer = ScriptedProducer(
            self.config,
            self.delivery_script,
            error_cb=overrides.get("error_cb"),
        )
        self._producers.append(producer)
        return producer

    def check(self, timeout: float | None = None) -> KafkaCheckResult:
        step = self.check_script.next_step()
        if isinstance(step, CheckDelegate):
            result = self._real.check(timeout=timeout)
        elif isinstance(step, CheckAvailable):
            self.status.mark_available()
            result = KafkaCheckResult(available=True)
        elif isinstance(step, CheckUnavailable):
            self.status.mark_unavailable(step.error_text)
            result = KafkaCheckResult(
                available=False,
                error_name=step.error_name,
                error_code=step.error_code,
                error_text=step.error_text,
            )
        elif isinstance(step, CheckRaise):
            raise step.exception
        else:
            result = self._real.check(timeout=timeout)
        with self._history_lock:
            self._check_history.append(result)
        return result

    @property
    def check_history(self) -> list[KafkaCheckResult]:
        with self._history_lock:
            return list(self._check_history)

    def ensure_available(self) -> bool:
        return self._real.ensure_available()

    def queue_buffered(
        self,
        topic: str,
        value: bytes | None = None,
        key: bytes | None = None,
        callback=None,
    ) -> None:
        if not self._producers:
            raise RuntimeError("no scripted producer created")
        self._producers[-1].queue_buffered(
            topic,
            value=value,
            key=key,
            callback=callback,
        )

    @property
    def flush_calls(self) -> list[float]:
        return [
            timeout
            for producer in self._producers
            for timeout in producer.flush_calls
        ]

    @property
    def flush_call_count(self) -> int:
        return len(self.flush_calls)

    def close_producers(self) -> None:
        for producer in self._producers:
            producer.close()
