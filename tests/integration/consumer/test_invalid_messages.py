from __future__ import annotations

import re
import time

import pytest
from qase.pytest import qase

from .data.datasets import corrupt_payloads, minimal_envelope

pytestmark = [pytest.mark.integration, pytest.mark.kafka, pytest.mark.consumer]


@qase.id(152)
@pytest.mark.p0
def test_t017_corrupt_messages_logged_disable_broker_and_not_buffered(
    make_consumer,
    events,
    publish,
    topics,
):
    valid = minimal_envelope(
        events,
        run_id="run-corrupt-valid",
        message="valid before corrupt",
    )
    corrupt = corrupt_payloads()
    consumer = make_consumer(consumer_order_window_ms=20)

    publish.publish_event(valid, topic_key="runs", partition=0)
    corrupt_records = [
        publish.publish_raw(
            "runs",
            payload,
            key=b"corrupt",
            partition=0,
        )
        for payload in corrupt
    ]

    consumer.start()
    assert consumer.wait_for_events(1, timeout=6.0)
    assert consumer.wait_until(
        lambda: consumer.status.available is False,
        timeout=6.0,
    )
    assert consumer.wait_for_errors(
        lambda error: "disabling broker" in error,
        timeout=6.0,
    )

    errors = consumer.errors
    invalid_entries = [error for error in errors if "invalid event" in error]
    assert len(invalid_entries) == len(corrupt)
    logged_offsets: set[str] = set()
    for entry in invalid_entries:
        match = re.search(
            r"invalid event topic=\S+ partition=(\d+) offset=(\d+): (.+)$",
            entry,
        )
        assert match is not None
        assert match.group(1) == "0"
        assert match.group(3).strip()
        logged_offsets.add(match.group(2))
    assert logged_offsets == {
        str(record.offset) for record in corrupt_records
    }
    assert any(
        f"invalid batch: {len(corrupt)} of {len(corrupt) + 1} "
        "messages failed; disabling broker" in error
        for error in errors
    )
    assert consumer.received == [valid.to_dict()]
    assert consumer.buffer_events() == [valid.to_dict()]

    later = minimal_envelope(
        events,
        run_id="run-corrupt-later",
        at=5.0,
        message="after halt",
    )
    publish.publish_event(later, topic_key="runs", partition=0)
    time.sleep(0.4)
    assert consumer.received == [valid.to_dict()]
    assert consumer.status.available is False


@qase.id(153)
@pytest.mark.p1
def test_t018_mixed_batch_processes_valid_commits_and_halts(
    make_consumer,
    events,
    publish,
    offsets,
    topics,
):
    first = minimal_envelope(
        events,
        run_id="run-mixed-first",
        at=0.0,
        message="first valid",
    )
    second = minimal_envelope(
        events,
        run_id="run-mixed-second",
        at=2.0,
        message="second valid",
    )
    corrupt = corrupt_payloads()[0]
    consumer = make_consumer(consumer_order_window_ms=20)

    first_record = publish.publish_event(
        first,
        topic_key="runs",
        partition=0,
    )
    publish.publish_raw(
        "runs",
        corrupt,
        key=b"corrupt",
        partition=0,
    )
    second_record = publish.publish_event(
        second,
        topic_key="runs",
        partition=0,
    )

    consumer.start()
    assert consumer.wait_for_events(2, timeout=10.0)
    assert consumer.wait_until(
        lambda: consumer.status.available is False,
        timeout=6.0,
    )
    assert consumer.wait_for_errors(
        lambda error: "disabling broker" in error,
        timeout=6.0,
    )
    ids = [item["event_id"] for item in consumer.received]
    assert len(ids) == 2
    assert first.event_id in ids
    assert second.event_id in ids
    assert len(consumer.buffer_events()) == 2
    assert any(
        "invalid batch: 1 of 3 messages failed; disabling broker" in error
        for error in consumer.errors
    )
    committed = offsets.wait_for_committed(
        topics.group_id,
        topics.topic_name("runs"),
        {0: second_record.offset + 1},
        timeout=10.0,
    )
    assert committed.get(0) == second_record.offset + 1
    assert first_record.offset == 0
