from __future__ import annotations

import time

from confluent_kafka import Producer

from src.clients.kafka import KafkaConfig
from ..data.delivery_scripts import (
    Deliver,
    DeliveryScript,
    ProduceCall,
    Raise,
    Reject,
    Timeout,
)


class ScriptedProducer:
    def __init__(
        self,
        config: KafkaConfig,
        script: DeliveryScript,
        *,
        error_cb=None,
    ) -> None:
        self.config = config
        self._script = script
        self._error_cb = error_cb
        self._real: Producer | None = None
        self._active: dict | None = None
        self.flush_calls: list[float] = []

    def _real_producer(self) -> Producer:
        if self._real is None:
            overrides = {}
            if self._error_cb is not None:
                overrides["error_cb"] = self._error_cb
            self._real = Producer(self.config.producer_config(**overrides))
        return self._real

    def produce(
        self,
        topic: str,
        value: bytes | None = None,
        key: bytes | None = None,
        callback=None,
        **kwargs,
    ) -> None:
        step = self._script.next_step()
        self._script.record_call(
            ProduceCall(topic=topic, value=value, key=key, step=step)
        )
        if isinstance(step, Raise):
            raise step.exception

        context = {"step": step, "callback": callback}
        self._active = context
        if isinstance(step, Deliver):
            user_callback = callback

            def on_delivery(err, msg) -> None:
                if self._active is context:
                    self._active = None
                if user_callback is not None:
                    user_callback(err, msg)

            self._real_producer().produce(
                topic,
                value=value,
                key=key,
                callback=on_delivery,
                **kwargs,
            )

    def poll(self, timeout: float = 0.0) -> int:
        context = self._active
        if context is None:
            return 0
        step = context["step"]
        if isinstance(step, Timeout):
            if timeout and timeout > 0:
                time.sleep(timeout)
            return 0
        if isinstance(step, Reject):
            if step.gate is not None:
                if step.started is not None:
                    step.started.set()
                wait_timeout = timeout if timeout and timeout > 0 else 0.0
                if not step.gate.wait(wait_timeout):
                    return 0
            self._active = None
            callback = context["callback"]
            if callback is not None:
                callback(step.error, None)
            return 1
        if isinstance(step, Deliver):
            if step.gate is not None:
                if step.started is not None:
                    step.started.set()
                wait_timeout = timeout if timeout and timeout > 0 else 0.0
                if not step.gate.wait(wait_timeout):
                    return 0
                return self._real_producer().poll(0)
            return self._real_producer().poll(
                timeout if timeout and timeout > 0 else 0.0
            )
        return 0

    def queue_buffered(
        self,
        topic: str,
        value: bytes | None = None,
        key: bytes | None = None,
        callback=None,
    ) -> None:
        self._real_producer().produce(
            topic,
            value=value,
            key=key,
            callback=callback,
        )

    def flush(self, timeout: float = 5.0) -> None:
        self.flush_calls.append(timeout)
        if self._real is not None:
            self._real.flush(timeout)

    def close(self) -> None:
        self.flush(5.0)
