from __future__ import annotations

from tests.integration.kafka.clients.consumer import ConsumedMessage
from tests.integration.kafka.data.factories import EventFactory
from tests.integration.kafka.steps.consume import ConsumeSteps, DedupCache


class FakeConsumer:
    group_id = "test-group"

    def __init__(self) -> None:
        self.committed = None

    def commit(self, messages):
        self.committed = messages
        return {0: len(messages)}


def test_dedup_cache_keeps_first_and_evicts_oldest():
    cache = DedupCache(maxsize=2)

    assert cache.add("a") is True
    assert cache.add("b") is True
    assert cache.add("a") is False
    assert cache.add("c") is True
    assert cache.add("a") is True


def test_deduplicate_processes_unique_event_once_and_commits_all():
    factory = EventFactory("run-6")
    event = factory.full()
    messages = [
        ConsumedMessage(
            topic="test.topic",
            partition=0,
            offset=index,
            key=None,
            value=event.to_bytes(),
            headers=[],
            timestamp=(0, 0),
        )
        for index in range(3)
    ]
    consumer = FakeConsumer()
    steps = ConsumeSteps(consumer)  # type: ignore[arg-type]

    result = steps.deduplicate(messages)

    assert result.unique_event_ids == {event.event_id}
    assert len(result.processed) == 1
    assert len(result.duplicates) == 2
    assert consumer.committed == messages


def test_deduplicate_keeps_first_occurrence_order():
    factory = EventFactory("run-7")
    first = factory.full()
    second = factory.full()
    duplicate_first = factory.duplicate(first)
    messages = [
        ConsumedMessage(
            topic="test.topic",
            partition=0,
            offset=index,
            key=None,
            value=event.to_bytes(),
            headers=[],
            timestamp=(0, 0),
        )
        for index, event in enumerate((first, second, duplicate_first))
    ]
    consumer = FakeConsumer()
    steps = ConsumeSteps(consumer)  # type: ignore[arg-type]

    result = steps.deduplicate(messages)

    assert [message.offset for message in result.processed] == [0, 1]
    assert [message.offset for message in result.duplicates] == [2]
    assert result.unique_event_ids == {first.event_id, second.event_id}
