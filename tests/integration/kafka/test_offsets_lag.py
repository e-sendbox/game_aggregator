from __future__ import annotations

import pytest

from tests.integration.kafka.steps.consume import ConsumeSteps

pytestmark = [pytest.mark.integration, pytest.mark.kafka]


def _assert_deliveries_ok(deliveries) -> None:
    for delivery in deliveries:
        assert delivery.ok, (
            f"delivery failed: {delivery.error_name}: {delivery.error_text}"
        )


# T-019,functional,A-08,S-02,D-02,"G-09,G-10","A-08;S-02;D-02;G-09,G-10",P0,Коммит офсета и расчёт lag согласованы,planned
@pytest.mark.p0
def test_t019_commit_offset_and_lag(topic, group, events, pipeline):
    batch = events.batch(5)
    result = pipeline.publish_read_commit(
        topic.name,
        batch,
        group,
        topic.partition_ids,
    )
    _assert_deliveries_ok(result.deliveries)
    assert len(result.messages) == len(batch)
    assert result.committed == result.end_offsets
    assert all(value == 0 for value in result.lag.values())


# T-020,functional,A-08,S-06,D-15,"G-09,G-12","A-08;S-06;D-15;G-09,G-12",P0,После простоя консьюмер догоняет очередь без потерь,planned
@pytest.mark.p0
def test_t020_catch_up_after_consumer_downtime(
    topic,
    group,
    events,
    publish,
    offsets,
    consumer_factory,
    consumer_credentials,
):
    first_batch = events.batch(3)
    _assert_deliveries_ok(publish.batch(topic.name, first_batch, key="same-key"))

    first = ConsumeSteps(consumer_factory(consumer_credentials, group))
    first.subscribe(topic.name)
    assert len(first.read_until(len(first_batch))) == len(first_batch)
    first.commit()
    first.close()

    second_batch = events.batch(5)
    _assert_deliveries_ok(publish.batch(topic.name, second_batch, key="same-key"))

    second = ConsumeSteps(consumer_factory(consumer_credentials, group))
    second.subscribe(topic.name)
    messages = second.read_until(len(second_batch))
    second.commit()
    second.close()

    assert {message.event.event_id for message in messages} == {
        event.event_id for event in second_batch
    }
    committed = offsets.committed(group, topic.name, topic.partition_ids)
    end_offsets = offsets.end_offsets(topic.name, topic.partition_ids)
    for partition in {message.partition for message in messages}:
        assert committed[partition] == end_offsets[partition]
    assert all(value == 0 for value in offsets.lag(group, topic.name, topic.partition_ids).values())


# T-021,functional,A-09,S-03,D-02,G-10,A-09;S-03;D-02;G-10,P1,Lag равен нулю после обработки всех событий,planned
@pytest.mark.p1
def test_t021_lag_is_zero_after_full_processing(
    topic,
    group,
    events,
    publish,
    consume,
    offsets,
):
    batch = events.batch(5)
    _assert_deliveries_ok(publish.batch(topic.name, batch))

    consume.subscribe(topic.name)
    assert len(consume.read_until(len(batch))) == len(batch)
    consume.commit()

    assert offsets.lag(group, topic.name, topic.partition_ids) == {
        partition: 0 for partition in topic.partition_ids
    }


# T-022,functional,A-09,S-05,D-15,"G-10,G-11","A-09;S-05;D-15;G-10,G-11",P0,При остановленном консьюмере lag растёт,planned
@pytest.mark.p0
def test_t022_lag_grows_while_consumer_is_stopped(
    topic,
    group,
    events,
    publish,
    offsets,
    consumer_factory,
    consumer_credentials,
):
    first_batch = events.batch(3)
    _assert_deliveries_ok(publish.batch(topic.name, first_batch, key="same-key"))

    consumer = ConsumeSteps(consumer_factory(consumer_credentials, group))
    consumer.subscribe(topic.name)
    assert len(consumer.read_until(len(first_batch))) == len(first_batch)
    consumer.commit()
    lag_before = offsets.lag(group, topic.name, topic.partition_ids)
    assert all(value == 0 for value in lag_before.values())
    consumer.close()

    second_batch = events.batch(5)
    _assert_deliveries_ok(publish.batch(topic.name, second_batch, key="same-key"))
    lag_after = offsets.lag(group, topic.name, topic.partition_ids)
    assert sum(lag_after.values()) > 0
    for partition in topic.partition_ids:
        assert lag_after[partition] >= lag_before[partition]


# T-023,functional,A-10,S-03,D-17,G-13,A-10;S-03;D-17;G-13,P0,Сброс на earliest возвращает чтение к офсету 0,planned
@pytest.mark.p0
def test_t023_reset_offsets_to_earliest(
    topic,
    group,
    events,
    publish,
    offsets,
    consumer_factory,
    consumer_credentials,
):
    batch = events.batch(5)
    _assert_deliveries_ok(publish.batch(topic.name, batch, key="same-key"))

    first = ConsumeSteps(consumer_factory(consumer_credentials, group))
    first.subscribe(topic.name)
    assert len(first.read_until(len(batch))) == len(batch)
    first.commit()
    first.close()

    reset = offsets.reset(group, topic.name, topic.partition_ids, "earliest")
    assert reset == {partition: 0 for partition in topic.partition_ids}

    second = ConsumeSteps(consumer_factory(consumer_credentials, group))
    second.subscribe(topic.name)
    messages = second.read_until(len(batch))
    assert len(messages) == len(batch)
    assert {message.event.event_id for message in messages} == {
        event.event_id for event in batch
    }
    for message in messages:
        assert message.offset < len(batch)


# T-024,functional,A-10,S-03,D-18,G-14,A-10;S-03;D-18;G-14,P0,Сброс на latest переводит чтение за конец,planned
@pytest.mark.p0
def test_t024_reset_offsets_to_latest(
    topic,
    group,
    events,
    publish,
    offsets,
    consumer_factory,
    consumer_credentials,
):
    old = events.batch(5)
    _assert_deliveries_ok(publish.batch(topic.name, old, key="same-key"))

    first = ConsumeSteps(consumer_factory(consumer_credentials, group))
    first.subscribe(topic.name)
    assert len(first.read_until(len(old))) == len(old)
    first.commit()
    first.close()

    end_offsets = offsets.end_offsets(topic.name, topic.partition_ids)
    reset = offsets.reset(group, topic.name, topic.partition_ids, "latest")
    assert reset == end_offsets

    new = events.batch(2)
    _assert_deliveries_ok(publish.batch(topic.name, new, key="same-key"))

    second = ConsumeSteps(consumer_factory(consumer_credentials, group))
    second.subscribe(topic.name)
    messages = second.read_until(len(new))
    assert len(messages) == len(new)
    assert {message.event.event_id for message in messages} == {
        event.event_id for event in new
    }


# T-025,functional,A-04,S-08,D-02,"G-05,G-14","A-04;S-08;D-02;G-05,G-14",P1,Состояние после сброса на latest не отдаёт старые события,planned
@pytest.mark.p1
def test_t025_read_from_end_after_latest_reset(
    topic,
    group,
    events,
    publish,
    offsets,
    consumer_factory,
    consumer_credentials,
):
    old = events.batch(5)
    _assert_deliveries_ok(publish.batch(topic.name, old, key="same-key"))

    first = ConsumeSteps(consumer_factory(consumer_credentials, group))
    first.subscribe(topic.name)
    assert len(first.read_until(len(old))) == len(old)
    first.commit()
    first.close()

    old_end = offsets.end_offsets(topic.name, topic.partition_ids)
    offsets.reset(group, topic.name, topic.partition_ids, "latest")

    new = events.batch(2)
    _assert_deliveries_ok(publish.batch(topic.name, new, key="same-key"))

    second = ConsumeSteps(consumer_factory(consumer_credentials, group))
    second.assign_end(topic.name, old_end)
    messages = second.read_until(len(new))
    assert len(messages) == len(new)
    assert {message.event.event_id for message in messages} == {
        event.event_id for event in new
    }
    for message in messages:
        assert message.offset >= old_end[message.partition]
