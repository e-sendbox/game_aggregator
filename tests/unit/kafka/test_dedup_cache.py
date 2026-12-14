from __future__ import annotations

from tests.integration.kafka.clients.consumer import ConsumedMessage
from tests.integration.kafka.data.factories import EventFactory
from tests.integration.kafka.steps.consume import ConsumeSteps, DedupCache


def test_dedup_cache_keeps_first_and_evicts_oldest():
    cache = DedupCache(maxsize=2)

    assert cache.add("a") is True
    assert cache.add("b") is True
    assert cache.add("a") is False
    assert cache.add("c") is True
    assert cache.add("a") is True


def test_process_with_dedup_counts_seen_and_unique():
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

    result = ConsumeSteps(consumer=None).process_with_dedup(messages)

    assert result.seen == 3
    assert result.unique == 1
    assert len(result.processed) == 1
    assert result.processed[0].event.event_id == event.event_id
