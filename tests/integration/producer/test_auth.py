from __future__ import annotations

import time

import pytest
from qase.pytest import qase

pytestmark = [pytest.mark.integration, pytest.mark.kafka, pytest.mark.producer]


@qase.id(135)
@pytest.mark.p0
def test_t030_auth_error_enters_unavailable_and_checks_timer(
    make_producer,
    probe,
    settings,
):
    invalid_password = f"{settings.password}-invalid"
    producer = make_producer(
        password_override=invalid_password,
        delivery_timeout_seconds=0.5,
        health_check_interval_seconds=0.05,
        startup_timeout_seconds=0.5,
    )
    started = time.monotonic()
    outcome = producer.publish_minimal(run_id="run-auth-error")
    elapsed = time.monotonic() - started
    result = outcome.result

    assert result.ok is False
    assert result.status == "unavailable"
    assert result.attempts == 1
    assert result.error_name == "_AUTHENTICATION"
    assert producer.status.available is False
    assert producer.faults.produce_call_count == 1
    assert any("_AUTHENTICATION" in error for error in producer.errors)
    assert elapsed < 1.0
    assert producer.faults.wait_for_check_results(2, timeout=5.0)
    results = producer.faults.check_results
    assert len(results) >= 2
    for check in results[-2:]:
        assert check.available is False
        assert check.error_name
        assert check.error_code is not None
        assert check.error_text
    assert producer.status.available is False
    assert producer.faults.produce_call_count == 1

    messages = probe.from_beginning(
        producer.topic_name("runs"),
        expected=1,
        timeout=0.3,
    )
    assert messages == []
