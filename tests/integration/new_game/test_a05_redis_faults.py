from __future__ import annotations

from datetime import datetime, timezone

import pytest
from qase.pytest import qase

from src.clients.redis import RedisConfig, RedisStreamClient
from tests.integration.new_game.data import pages
from tests.integration.new_game.steps.collect_steps import RecordingWorker


pytestmark = [pytest.mark.integration, pytest.mark.new_game]


def _today():
    return datetime.now(timezone.utc).date()


def _use_proxy_redis(site_researcher, proxy):
    site_researcher.config["redis"]["url"] = proxy.url
    site_researcher.service.redis = RedisStreamClient(
        RedisConfig.from_app_config(site_researcher.config)
    )


def _prepare_proxy_success(site_researcher, emulator, path):
    site_researcher.config["research"]["max_pages"] = 1
    emulator.serve_empty_home()
    emulator.serve_listing(1, [pages.listing_card("proxy-game", "Proxy Game", _today())])
    emulator.serve_game_page("proxy-game")


@qase.id(194)
def test_t035_xadd_failure_after_write_finds_existing_entry(
    site_researcher,
    emulator,
    redis_fault_proxy,
    redis_steps,
    collect_steps,
):
    _prepare_proxy_success(site_researcher, emulator, "/tmp")
    _use_proxy_redis(site_researcher, redis_fault_proxy)
    redis_fault_proxy.controller.fail_next_xadd(["fail_after_write"])

    result = collect_steps.call_collect_to_redis(
        site_researcher.service,
        "run-t035",
        _today(),
        days_back=1,
    )

    assert result.error is None
    assert result.summary == {
        "run_id": "run-t035",
        "pages": 2,
        "total_found": 1,
        "parse_errors_total": 0,
        "last_page": 1,
    }
    records = redis_steps.page_records_for_run("run-t035")
    assert [(r.source, r.page) for r in records] == [
        ("carousel", 0),
        ("listing", 1),
    ]
    assert records[1].slugs == ["proxy-game"]
    controller = redis_fault_proxy.controller
    assert controller.xadd_attempts == 2
    assert controller.xadd_applied == 2
    assert controller.xadd_connections_dropped == 1


@qase.id(198)
def test_t039_two_xadd_failures_then_success_writes_page_once(
    site_researcher,
    emulator,
    redis_fault_proxy,
    redis_steps,
    collect_steps,
):
    _prepare_proxy_success(site_researcher, emulator, "/tmp")
    _use_proxy_redis(site_researcher, redis_fault_proxy)
    redis_fault_proxy.controller.fail_next_xadd(["fail_before", "fail_before"])

    result = collect_steps.call_collect_to_redis(
        site_researcher.service,
        "run-t039",
        _today(),
        days_back=1,
    )

    assert result.error is None
    assert result.summary == {
        "run_id": "run-t039",
        "pages": 2,
        "total_found": 1,
        "parse_errors_total": 0,
        "last_page": 1,
    }
    records = redis_steps.page_records_for_run("run-t039")
    assert [(r.source, r.page) for r in records] == [
        ("carousel", 0),
        ("listing", 1),
    ]
    assert [r.slugs for r in records] == [[], ["proxy-game"]]
    controller = redis_fault_proxy.controller
    assert controller.xadd_attempts == 4
    assert controller.xadd_applied == 2
    assert controller.xadd_connections_dropped == 2


@qase.id(195)
def test_t036_persistent_xadd_failure_keeps_early_pages_and_worker_cleanup_fails(
    site_researcher,
    emulator,
    redis_fault_proxy,
    redis_steps,
    collect_steps,
    worker_steps,
    redis_admin,
):
    _prepare_proxy_success(site_researcher, emulator, "/tmp")
    _use_proxy_redis(site_researcher, redis_fault_proxy)
    controller = redis_fault_proxy.controller
    controller.fail_next_xadd(["ok", "fail_before", "fail_before", "fail_before"])

    worker = RecordingWorker(site_researcher.collect_worker)
    site_researcher.collect_worker = worker
    result = collect_steps.call_research_new_game(site_researcher)
    run_id = site_researcher.rl.run_id

    assert result.error is not None
    assert worker.calls == []
    failed = [
        kwargs
        for event_type, kwargs in site_researcher.rl.events
        if event_type == "run.failed"
    ]
    assert len(failed) == 1
    assert failed[0]["status"] == "failed"
    records = redis_steps.page_records_for_run(run_id)
    assert [(r.source, r.page) for r in records] == [("carousel", 0)]
    assert controller.xadd_attempts == 4
    assert controller.xadd_connections_dropped == 3

    # Вторая часть: реальный процесс воркера при упавшем после первой страницы Redis.
    redis_steps.clear()
    emulator.clear()
    _prepare_proxy_success(site_researcher, emulator, "/tmp")
    controller.reset()
    controller.offline_after_xadd_success(1)
    site_researcher.config["redis"]["run_initial_ttl_seconds"] = 15.0
    site_researcher.config["logging"]["error_file"] = "worker-error.log"
    process = worker_steps.start(
        extra_args=[
            "--initial-ttl",
            "15",
            "--ttl",
            "2",
            "--heartbeat-interval",
            "0.3",
            "--heartbeat-retry-interval",
            "0.2",
        ]
    )
    code = worker_steps.wait(process, timeout=30)

    assert code == 1, process.stderr
    error_text = worker_steps.read_error_log()
    assert "research_worker failed" in error_text
    assert "research_worker cleanup failed" in error_text
    assert redis_admin.exists("research:run")
    assert redis_admin.wait_for_key_absent("research:run", timeout=4.0)
    assert redis_steps.forbidden_keys() == []
    assert redis_steps.markers() == []
    entries = redis_steps.page_records()
    assert [(r.source, r.page) for r in entries] == [("carousel", 0)]
