from __future__ import annotations

import pytest

pytestmark = [pytest.mark.integration, pytest.mark.kafka]


# T-009,functional,A-11,S-19,D-06,"G-09,G-15","A-11;S-19;D-06;G-09,G-15",P0,Повтор event_id обработан один раз; офсет продвинут,planned
@pytest.mark.p0
def test_t009_dedup_by_event_id(topic, events, publish, consume, offsets):
    event = events.full()
    deliveries = publish.duplicate(topic.name, event)
    assert all(delivery.ok for delivery in deliveries)

    consume.assign_beginning(topic.name, topic.partition_ids)
    messages = consume.read_until(2)
    assert len(messages) == 2
    assert {message.event.event_id for message in messages} == {event.event_id}

    result = consume.process_with_dedup(messages)
    assert result.seen == 2
    assert result.unique == 1
    assert len(result.processed) == 1
    assert {message.event.event_id for message in result.processed} == {event.event_id}

    consume.commit()
    committed = consume.committed(topic.name, topic.partition_ids)
    end_offsets = offsets.end_offsets(topic.name, topic.partition_ids)
    for partition in {message.partition for message in messages}:
        assert committed[partition] == end_offsets[partition]
