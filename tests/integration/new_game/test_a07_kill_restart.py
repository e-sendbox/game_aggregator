from __future__ import annotations

import json
import time
from datetime import datetime, timezone

import pytest
from qase.pytest import qase

from tests.integration.new_game.data import pages


pytestmark = [pytest.mark.integration, pytest.mark.new_game]


def _today():
    return datetime.now(timezone.utc).date()


@qase.id(199)
def test_t040_hard_kill_after_partial_pages_keeps_pages_and_lock_until_ttl(
    new_game_config,
    emulator,
    emulator_gate,
    redis_steps,
    db_steps,
    worker_steps,
    redis_admin,
):
    today = _today()
    new_game_config["research"]["max_pages"] = 10
    new_game_config["redis"]["run_initial_ttl_seconds"] = 30.0
    emulator.serve_empty_home()
    emulator.serve_listing(
        1,
        [pages.listing_card("partial-one", "Partial One", today)],
    )
    gate = emulator_gate()
    emulator.serve_listing(
        2,
        [pages.listing_card("partial-two", "Partial Two", today)],
        gate=gate,
    )

    process = worker_steps.start(
        extra_args=[
            "--initial-ttl",
            "30",
            "--ttl",
            "2",
            "--heartbeat-interval",
            "0.3",
            "--heartbeat-retry-interval",
            "0.2",
        ]
    )
    assert gate.arrived.wait(timeout=35.0), process.stderr
    records_before = redis_steps.page_records()
    assert [(r.source, r.page, r.slugs) for r in records_before] == [
        ("carousel", 0, []),
        ("listing", 1, ["partial-one"]),
    ]
    lock_before = redis_steps.run_lock_raw()
    assert lock_before is not None
    assert lock_before["pid"] == process.pid
    assert lock_before["type"] == "research"
    assert lock_before["expires_at"] > time.time()

    code = worker_steps.kill(process, timeout=5)
    assert code is not None
    killed_at = time.time()
    lock_after = redis_steps.run_lock_raw()
    assert lock_after is not None
    assert lock_after["pid"] == process.pid
    assert lock_after["type"] == "research"
    assert lock_after["expires_at"] > killed_at

    records_after = redis_steps.page_records()
    assert [(r.source, r.page) for r in records_after] == [
        ("carousel", 0),
        ("listing", 1),
    ]
    assert records_after[1].slugs == ["partial-one"]
    assert db_steps.counts()["researches"] == 0
    assert db_steps.counts()["collect_runs"] == 0
    assert db_steps.counts()["games"] == 0
    assert redis_steps.forbidden_keys() == []
    assert redis_steps.markers() == []
    assert all(entry["kind"] == "page" for entry in redis_steps.raw_stream_entries())

    assert redis_admin.wait_for_key_absent("research:run", timeout=4.0)
    expired_at = time.time()
    assert expired_at - killed_at <= 4.0
    assert redis_steps.markers() == []
    gate.open()


@qase.id(200)
def test_t041_retry_after_failure_uses_new_run_id_and_worker_dedups_old_pages(
    site_researcher,
    emulator,
    redis_steps,
    collect_steps,
    db_steps,
):
    today = _today()
    emulator.serve_empty_home()
    emulator.serve_listing(
        1,
        [
            pages.listing_card("old-one", "Old One", today),
            pages.listing_card("shared-one", "Shared One", today),
        ],
    )
    emulator.serve_listing_drop(2)
    old_result = collect_steps.call_collect_to_redis(
        site_researcher.service,
        "run-old",
        today,
        days_back=1,
    )
    assert old_result.error is not None
    old_records = redis_steps.page_records_for_run("run-old")
    assert [(r.source, r.page) for r in old_records] == [
        ("carousel", 0),
        ("listing", 1),
    ]

    emulator.clear()
    emulator.serve_empty_home()
    emulator.serve_listing(
        1,
        [
            pages.listing_card("shared-one", "Shared One", today),
            pages.listing_card("new-one", "New One", today),
        ],
    )
    site_researcher.config["research"]["max_pages"] = 1

    started_at = datetime.now(timezone.utc)
    new_result = site_researcher.collect_new_games(
        "run-new",
        today,
        started_at,
        days_back=1,
    )

    assert new_result["summary"] == {
        "run_id": "run-new",
        "pages": 2,
        "total_found": 2,
        "parse_errors_total": 0,
        "last_page": 1,
    }
    worker_result = new_result["worker_result"]
    assert worker_result["pages"] == 4
    assert worker_result["total_found"] == 4
    assert worker_result["unique_found"] == 3
    assert worker_result["parse_errors_total"] == 0
    assert redis_steps.page_records() == []
    assert sorted(db_steps.game_slugs()) == ["new-one", "old-one", "shared-one"]
    research = db_steps.research_json(new_result["research_id"])
    assert research is not None
    assert len(research["day_game_ids"]) == 3
    assert len(research["new_in_research_ids"]) == 3
    assert len(research["new_in_db_ids"]) == 3
    assert db_steps.collect_run_research_id("run-new") == new_result["research_id"]
    assert db_steps.collect_run_research_id("run-old") is None


@qase.id(201)
def test_t042_after_kill_409_until_ttl_then_new_worker_processes_old_and_new_pages(
    new_game_config,
    emulator,
    emulator_gate,
    api_client,
    api_steps,
    redis_steps,
    redis_admin,
    db_steps,
):
    today = _today()
    new_game_config["research"]["max_pages"] = 10
    new_game_config["redis"]["run_initial_ttl_seconds"] = 30.0
    emulator.serve_empty_home()
    emulator.serve_listing(
        1,
        [
            pages.listing_card("legacy-game", "Legacy Game", today),
            pages.listing_card("shared-game", "Shared Game", today),
        ],
    )
    gate = emulator_gate()
    emulator.serve_listing(
        2,
        [pages.listing_card("blocked-page-game", "Blocked", today)],
        gate=gate,
    )
    launcher = api_client.use_harness_popen(
        extra_args=[
            "--initial-ttl",
            "30",
            "--ttl",
            "2",
            "--heartbeat-interval",
            "0.3",
            "--heartbeat-retry-interval",
            "0.2",
        ]
    )

    first = api_steps.post_run({})
    assert first.status_code == 200
    first_pid = first.body["pid"]
    assert gate.arrived.wait(timeout=35.0), "first worker did not reach listing page 2"
    old_records = redis_steps.page_records()
    old_run_ids = {record.run_id for record in old_records}
    assert len(old_records) == 2
    assert len(old_run_ids) == 1
    assert all(old_run_ids)

    proc = next(p for p in launcher.processes if p.pid == first_pid)
    proc.kill()
    launcher.wait_process(first_pid, timeout=5.0)
    second = api_steps.post_run({})
    assert second.status_code == 409
    assert second.body == {}
    gate.open()
    assert redis_admin.wait_for_key_absent("research:run", timeout=5.0)

    # После истечения TTL новый запуск проходит; старые и новые записи обрабатываются вместе.
    emulator.clear()
    emulator.serve_empty_home()
    emulator.serve_listing(
        1,
        [
            pages.listing_card("shared-game", "Shared Game", today),
            pages.listing_card("fresh-game", "Fresh Game", today),
        ],
    )
    emulator.serve_default_games(["legacy-game", "shared-game", "fresh-game"])
    new_game_config["research"]["max_pages"] = 1

    started = api_steps.post_run({})
    assert started.status_code == 200
    new_pid = started.body["pid"]
    code = launcher.wait_process(new_pid, timeout=35.0)
    assert code == 0, "new worker did not finish successfully"

    assert redis_steps.page_records() == []
    assert redis_steps.run_lock_exists() is False
    assert redis_steps.forbidden_keys() == []
    assert redis_steps.markers() == []
    assert sorted(db_steps.game_slugs()) == [
        "fresh-game",
        "legacy-game",
        "shared-game",
    ]
    runs = db_steps.reader.collect_runs()
    assert len(runs) == 1
    assert runs[0].run_id not in old_run_ids
    research = db_steps.research_json(runs[0].research_id)
    assert research is not None
    assert len(research["day_game_ids"]) == 3
    assert len(research["new_in_research_ids"]) == 3
    assert len(research["new_in_db_ids"]) == 3
