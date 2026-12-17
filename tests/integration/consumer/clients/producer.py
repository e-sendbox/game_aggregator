from __future__ import annotations

import threading
import time
from dataclasses import dataclass

from confluent_kafka import KafkaException, Producer

from src.clients.kafka import KafkaConfig


@dataclass(frozen=True)
class PublishedRecord:
    topic: str
    partition: int
    offset: int


class TestProducer:
    def __init__(self, config: KafkaConfig) -> None:
        self._producer = Producer(config.producer_config())

    def publish_raw(
        self,
        topic: str,
        value: bytes,
        *,
        key: bytes | None = None,
        partition: int | None = None,
        timeout: float = 10.0,
    ) -> PublishedRecord:
        done = threading.Event()
        outcome: dict[str, object] = {}

        def callback(err, msg) -> None:
            if err is not None:
                outcome["error"] = err
            elif msg is not None:
                outcome["record"] = PublishedRecord(
                    topic=msg.topic(),
                    partition=msg.partition(),
                    offset=msg.offset(),
                )
            done.set()

        kwargs: dict[str, object] = {"value": value, "callback": callback}
        if key is not None:
            kwargs["key"] = key
        if partition is not None:
            kwargs["partition"] = partition
        self._producer.produce(topic, **kwargs)
        self._producer.poll(0)
        deadline = time.monotonic() + timeout
        while not done.is_set() and time.monotonic() < deadline:
            self._producer.poll(0.05)
        if not done.is_set():
            self._producer.flush(1.0)
            raise TimeoutError(f"delivery timeout for topic {topic}")
        if "error" in outcome:
            raise KafkaException(outcome["error"])
        record = outcome.get("record")
        if not isinstance(record, PublishedRecord):
            raise RuntimeError("delivery callback returned no record")
        return record

    def publish_many(
        self,
        records: list[tuple[str, bytes, bytes | None, int | None]],
        *,
        timeout: float = 30.0,
    ) -> int:
        errors: list[object] = []
        delivered = 0
        lock = threading.Lock()
        done = threading.Event()
        total = len(records)
        if total == 0:
            return 0

        def callback(err, msg) -> None:
            nonlocal delivered
            with lock:
                if err is not None:
                    errors.append(err)
                else:
                    delivered += 1
                if delivered + len(errors) >= total:
                    done.set()

        for topic, value, key, partition in records:
            kwargs: dict[str, object] = {"value": value, "callback": callback}
            if key is not None:
                kwargs["key"] = key
            if partition is not None:
                kwargs["partition"] = partition
            self._producer.produce(topic, **kwargs)
            self._producer.poll(0)
        deadline = time.monotonic() + timeout
        while not done.is_set() and time.monotonic() < deadline:
            self._producer.poll(0.05)
        if errors:
            raise KafkaException(errors[0])
        if not done.is_set():
            raise TimeoutError("batch delivery timeout")
        return delivered

    def flush(self, timeout: float = 5.0) -> None:
        self._producer.flush(timeout)

    def close(self) -> None:
        self.flush()
