from __future__ import annotations

import time

import pytest
from qase.pytest import qase

from .data.datasets import minimal_envelope

pytestmark = [pytest.mark.integration, pytest.mark.kafka, pytest.mark.consumer]


@qase.id(150)
@pytest.mark.p0
def test_t015_runtime_auth_failure_disables_broker_and_logs(
    make_consumer,
    make_auth_user,
    security_admin,
    settings,
    fault_proxy,
    events,
    publish,
    offsets,
    topics,
):
    username, password = make_auth_user()
    rotated_password = f"{password}-rotated"
    before = minimal_envelope(
        events,
        run_id="run-auth-before",
        at=0.0,
        message="before revoke",
    )
    after = minimal_envelope(
        events,
        run_id="run-auth-after",
        at=1.0,
        message="after revoke",
    )
    consumer = make_consumer(
        username_override=username,
        password_override=password,
        bootstrap_servers=fault_proxy.bootstrap_servers,
        consumer_order_window_ms=20,
    )
    consumer.start()
    assert consumer.wait_for_subscription(timeout=6.0)
    assert consumer.wait_for_available(True, timeout=6.0)

    before_record = publish.publish_event(before, topic_key="runs", partition=0)
    assert consumer.wait_for_events(1, timeout=6.0)
    assert offsets.wait_for_records(
        topics.group_id,
        [before_record],
        timeout=6.0,
    )
    buffer_before = consumer.buffer_events()

    security_admin.update_password(username, rotated_password)
    fault_proxy.stop()
    time.sleep(0.15)
    fault_proxy.start()

    assert consumer.wait_for_errors(
        lambda error: "_AUTHENTICATION" in error
        or "SASL authentication" in error,
        timeout=12.0,
    )
    assert consumer.wait_until(
        lambda: consumer.status.available is False,
        timeout=6.0,
    )

    after_record = publish.publish_event(after, topic_key="runs", partition=0)
    time.sleep(0.4)

    assert consumer.has_thread is True
    assert consumer.received == [before.to_dict()]
    assert consumer.buffer_events() == buffer_before
    assert after_record.offset > before_record.offset
    committed = offsets.committed_offsets(
        topics.group_id,
        topics.topic_name("runs"),
    )
    assert committed.get(0) == before_record.offset + 1
    auth_errors = [
        error
        for error in consumer.errors
        if "_AUTHENTICATION" in error
        or "SASL authentication" in error
    ]
    assert auth_errors
    secrets = (password, rotated_password, settings.password)
    assert all(
        secret not in error
        for error in consumer.errors
        for secret in secrets
    )
    consumer.stop()
    assert consumer.has_thread is False
    assert consumer.has_consumer is False


@qase.id(151)
@pytest.mark.p1
def test_t016_bootstrap_auth_failure_and_recovery(
    make_consumer,
    make_auth_user,
    settings,
    events,
    publish,
    offsets,
    topics,
):
    username, password = make_auth_user()
    invalid_password = f"{password}-invalid"
    event = minimal_envelope(
        events,
        run_id="run-auth-recovery",
        message="after auth recovery",
    )
    event_record = publish.publish_event(event, topic_key="runs", partition=0)

    bad_consumer = make_consumer(
        group_id=topics.group_id,
        username_override=username,
        password_override=invalid_password,
        startup_timeout_seconds=1.0,
        retry_interval=0.1,
    )
    bad_consumer.start()
    assert bad_consumer.wait_until(
        lambda: bad_consumer.status_snapshot.get("last_check_at") is not None,
        timeout=6.0,
    )
    time.sleep(0.3)
    bad_snapshot = bad_consumer.status_snapshot
    assert bad_snapshot["enabled"] is True
    assert bad_snapshot["available"] is False
    last_error = bad_snapshot.get("last_error") or ""
    assert last_error
    assert all(
        secret not in last_error
        for secret in (password, invalid_password, settings.password)
    )
    assert bad_consumer.has_thread is True
    assert bad_consumer.received == []
    assert bad_consumer.buffer_events() == []
    assert offsets.committed_offsets(
        topics.group_id,
        topics.topic_name("runs"),
    ) == {}
    bad_consumer.stop()
    assert bad_consumer.has_thread is False

    good_consumer = make_consumer(
        group_id=topics.group_id,
        username_override=username,
        password_override=password,
        consumer_order_window_ms=20,
    )
    good_consumer.start()
    assert good_consumer.wait_for_subscription(timeout=6.0)
    assert good_consumer.wait_for_available(True, timeout=6.0)
    assert good_consumer.wait_for_events(1, timeout=10.0)
    assert good_consumer.received == [event.to_dict()]
    assert good_consumer.buffer_events() == [event.to_dict()]
    assert offsets.wait_for_committed(
        topics.group_id,
        event_record.topic,
        {event_record.partition: event_record.offset + 1},
        timeout=10.0,
    ).get(event_record.partition) == event_record.offset + 1
    assert good_consumer.errors == []
    good_consumer.stop()
    assert good_consumer.has_thread is False
