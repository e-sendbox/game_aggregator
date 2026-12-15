from __future__ import annotations

from collections import OrderedDict
from dataclasses import dataclass

from ..clients.consumer import ConsumedMessage, KafkaConsumer


@dataclass(frozen=True)
class DedupResult:
    processed: list[ConsumedMessage]
    duplicates: list[ConsumedMessage]
    unique_event_ids: set[str]
    committed_offsets: dict[int, int]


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
    def __init__(self, consumer: KafkaConsumer) -> None:
        self._consumer = consumer
        self.group_id = consumer.group_id

    def from_beginning(
        self,
        topic: str,
        *,
        expected: int | None = None,
        timeout: float = 5.0,
    ) -> list[ConsumedMessage]:
        self._consumer.assign_all(topic)
        return self._consumer.read_messages(
            max_messages=expected, timeout=timeout
        )

    def from_end(
        self,
        topic: str,
        *,
        expected: int | None = None,
        timeout: float = 5.0,
    ) -> list[ConsumedMessage]:
        self._consumer.assign_all(topic)
        return self._consumer.read_messages(
            max_messages=expected, timeout=timeout
        )

    def from_offset(
        self,
        topic: str,
        partition: int,
        offset: int,
        *,
        expected: int | None = None,
        timeout: float = 5.0,
    ) -> list[ConsumedMessage]:
        return self._consumer.read_from_offset(
            topic,
            partition,
            offset,
            max_messages=expected,
            timeout=timeout,
        )

    def limited(
        self,
        topic: str,
        limit: int,
        *,
        timeout: float = 5.0,
    ) -> list[ConsumedMessage]:
        self._consumer.assign_all(topic)
        return self._consumer.read_messages(
            max_messages=limit, timeout=timeout
        )

    def all_partitions(
        self,
        topic: str,
        *,
        expected: int | None = None,
        timeout: float = 5.0,
    ) -> list[ConsumedMessage]:
        self._consumer.assign_all(topic)
        return self._consumer.read_messages(
            max_messages=expected, timeout=timeout
        )

    def commit(self, messages: list[ConsumedMessage]) -> dict[int, int]:
        return self._consumer.commit(messages)

    def deduplicate(
        self,
        messages: list[ConsumedMessage],
        cache: DedupCache | None = None,
    ) -> DedupResult:
        cache = cache or DedupCache()
        processed: list[ConsumedMessage] = []
        duplicates: list[ConsumedMessage] = []
        unique_ids: set[str] = set()
        for message in messages:
            event_id = message.event().event_id
            if not cache.add(event_id):
                duplicates.append(message)
                continue
            unique_ids.add(event_id)
            processed.append(message)
        committed = self._consumer.commit(messages)
        return DedupResult(
            processed=processed,
            duplicates=duplicates,
            unique_event_ids=unique_ids,
            committed_offsets=committed,
        )

    def close(self) -> None:
        self._consumer.close()
