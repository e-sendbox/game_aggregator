from __future__ import annotations

import time

import pytest
from qase.pytest import qase

from .data.delivery_scripts import (
    CheckAvailable,
    CheckScript,
    CheckUnavailable,
)

pytestmark = [pytest.mark.integration, pytest.mark.kafka, pytest.mark.producer]


@qase.id(117)
@pytest.mark.p0
def test_t016_unavailable_mode_skips_new_events(
    make_producer,
    fault_proxy,
    probe,
):
    producer = make_producer(
        bootstrap_servers=fault_proxy.bootstrap_servers,
        prime_available=False,
        delivery_timeout_seconds=0.3,
        health_check_interval_seconds=60.0,
        startup_timeout_seconds=0.5,
    )
    connected = producer.connect()
    assert connected.available is True
    checks_after_connect = producer.faults.check_call_count

    fault_proxy.stop()
    setup_result = producer.publish_minimal(run_id="run-setup")
    assert setup_result.result.status == "unavailable"
    assert setup_result.result.attempts == 3
    assert producer.status.available is False
    assert producer.faults.produce_call_count == 3

    started = time.monotonic()
    skipped = producer.publish_minimal(run_id="run-skipped")
    elapsed = time.monotonic() - started

    assert skipped.result.ok is False
    assert skipped.result.status == "unavailable"
    assert skipped.result.attempts == 0
    assert elapsed < 0.2
    assert producer.faults.produce_call_count == 3
    assert producer.faults.check_call_count == checks_after_connect

    skipped_again = producer.publish_minimal(run_id="run-skipped-2")
    assert skipped_again.result.ok is False
    assert skipped_again.result.status == "unavailable"
    assert skipped_again.result.attempts == 0
    assert producer.faults.produce_call_count == 3
    assert producer.faults.check_call_count == checks_after_connect

    messages = probe.from_beginning(
        producer.topic_name("runs"),
        expected=1,
        timeout=0.3,
    )
    assert messages == []


@qase.id(118)
@pytest.mark.p1
def test_t033_producer_init_failure_enters_unavailable(make_producer, probe):
    check_script = CheckScript(
        [
            CheckAvailable(),
            CheckUnavailable(),
            CheckUnavailable(),
            CheckAvailable(),
        ],
        default=CheckUnavailable(),
    )
    producer = make_producer(
        producer_config_overrides={"acks": "0"},
        prime_available=False,
        health_check_interval_seconds=0.2,
        startup_timeout_seconds=0.5,
        check_script=check_script,
    )
    connected = producer.connect()
    assert connected.available is True
    assert producer.status.available is True
    checks_after_connect = len(producer.faults.check_results)

    outcome = producer.publish_minimal(run_id="run-init-fail")
    result = outcome.result

    assert result.ok is False
    assert result.status == "unavailable"
    assert result.attempts == 0
    assert result.error_name == "_INVALID_ARG"
    assert producer.status.available is False
    assert producer.faults.produce_call_count == 0
    assert any("producer init failed" in error for error in producer.errors)
    assert any("acks" in error for error in producer.errors)

    assert producer.faults.wait_for_check_results(
        checks_after_connect + 1,
        timeout=3.0,
    )
    first_failed = producer.faults.check_results[checks_after_connect]
    assert first_failed.available is False
    assert first_failed.error_name == "_ALL_BROKERS_DOWN"
    assert first_failed.error_code == -187
    assert first_failed.error_text
    assert producer.status.available is False

    skipped = producer.publish_minimal(run_id="run-init-fail-unavailable")
    assert skipped.result.status == "unavailable"
    assert skipped.result.attempts == 0
    assert skipped.result.error_name == "BROKER_UNAVAILABLE"
    assert producer.faults.produce_call_count == 0

    assert producer.faults.wait_for_check_results(
        checks_after_connect + 2,
        timeout=3.0,
    )
    second_failed = producer.faults.check_results[checks_after_connect + 1]
    assert second_failed.available is False
    assert second_failed.error_name == "_ALL_BROKERS_DOWN"
    assert second_failed.error_code == -187
    assert second_failed.error_text
    assert producer.status.available is False

    assert producer.faults.wait_for_check_results(
        checks_after_connect + 3,
        timeout=3.0,
    )
    recovered = producer.faults.check_results[checks_after_connect + 2]
    assert recovered.available is True
    assert producer.faults.wait_for_status(True, timeout=2.0)
    assert producer.status.available is True

    results_after_recovery = len(producer.faults.check_results)
    time.sleep(0.5)
    assert len(producer.faults.check_results) == results_after_recovery
    assert producer.status.available is True

    messages = probe.from_beginning(
        producer.topic_name("runs"),
        expected=1,
        timeout=0.3,
    )
    assert messages == []
