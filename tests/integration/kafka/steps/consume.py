from __future__ import annotations

import time
from collections import OrderedDict
from dataclasses import dataclass, field

from ..clients.consumer import ConsumedMessage, KafkaConsumerClient


@dataclass
class DedupResult:
    processed: list[ConsumedMessage] = field(default_factory=list)
    seen: int = 0
    unique: int = 0


class DedupCache:
    def __init__(self, maxsize: int = 10000) -> None:
        self.maxsize = maxsize
        self._seen: OrderedDict[str, None] = OrderedDict()

    def add(self, event_id: str) -> bool:
        if event_id in self._seen:
            return False
        self._seen[event_id] = None
        if len(self._seen) > self.maxsize:
            self._seen.popitem(last=False)
        return True


class ConsumeSteps:
    def __init__(self, consumer: KafkaConsumerClient) -> None:
        self.consumer = consumer

    def assign_beginning(self, topic: str, partitions: list[int]) -> None:
        self.consumer.assign(topic, partitions)

    def assign_end(self, topic: str, end_offsets: dict[int, int]) -> None:
        self.consumer.assign(topic, end_offsets.keys(), offsets=end_offsets)

    def assign_offset(self, topic: str, partition: int, offset: int) -> None:
        self.consumer.assign(topic, [partition], offsets={partition: offset})

    def subscribe(self, topic: str) -> None:
        self.consumer.subscribe([topic])

    def poll_many(
        self,
        limit: int,
        timeout: float = 10.0,
        idle_timeout: float = 0.5,
    ) -> list[ConsumedMessage]:
        return self.consumer.poll_many(limit, timeout=timeout, idle_timeout=idle_timeout)

    def read_until(
        self,
        expected: int,
        timeout: float = 10.0,
        idle_timeout: float = 0.5,
    ) -> list[ConsumedMessage]:
        return self.poll_many(expected, timeout=timeout, idle_timeout=idle_timeout)

    def read_limit(
        self,
        limit: int,
        timeout: float = 10.0,
        idle_timeout: float = 0.5,
    ) -> list[ConsumedMessage]:
        return self.poll_many(limit, timeout=timeout, idle_timeout=idle_timeout)

    def read_from_offset(
        self,
        topic: str,
        partition: int,
        offset: int,
        limit: int = 1000,
        timeout: float = 10.0,
        idle_timeout: float = 0.5,
    ) -> list[ConsumedMessage]:
        self.assign_offset(topic, partition, offset)
        return self.poll_many(limit, timeout=timeout, idle_timeout=idle_timeout)

    def read_empty(
        self,
        topic: str,
        partitions: list[int],
        timeout: float = 2.0,
    ) -> tuple[list[ConsumedMessage], float]:
        self.assign_beginning(topic, partitions)
        return self._read_empty_current(timeout)

    def read_empty_at(
        self,
        topic: str,
        offsets: dict[int, int],
        timeout: float = 2.0,
    ) -> tuple[list[ConsumedMessage], float]:
        self.assign_end(topic, offsets)
        return self._read_empty_current(timeout)

    def _read_empty_current(
        self,
        timeout: float,
    ) -> tuple[list[ConsumedMessage], float]:
        started = time.monotonic()
        messages: list[ConsumedMessage] = []
        deadline = started + timeout
        while time.monotonic() < deadline:
            message = self.consumer.poll(max(0.01, deadline - time.monotonic()))
            if message is not None:
                messages.append(message)
                break
        return messages, time.monotonic() - started

    def commit(self) -> None:
        self.consumer.commit()

    def committed(self, topic: str, partitions: list[int]) -> dict[int, int]:
        return self.consumer.committed(topic, partitions)

    def close(self) -> None:
        self.consumer.close()

    def process_with_dedup(
        self,
        messages: list[ConsumedMessage],
        cache: DedupCache | None = None,
    ) -> DedupResult:
        cache = cache or DedupCache()
        result = DedupResult(seen=len(messages))
        for message in messages:
            event_id = str(message.event.to_dict()["event_id"])
            if cache.add(event_id):
                result.processed.append(message)
        result.unique = len(result.processed)
        return result
