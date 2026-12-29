from __future__ import annotations

from datetime import datetime, timezone

import pytest
from qase.pytest import qase

from tests.integration.new_game.data import pages
from tests.integration.new_game.steps.collect_steps import (
    PipelineRecorder,
    RecordingWorker,
)


pytestmark = [pytest.mark.integration, pytest.mark.new_game]


def _today():
    return datetime.now(timezone.utc).date()


@qase.id(167)
def test_t008_collector_keeps_duplicates_worker_dedups_by_slug(
    site_researcher,
    emulator,
    redis_steps,
    collect_steps,
    db_steps,
):
    today = _today()
    site_researcher.config["research"]["max_pages"] = 1
    emulator.serve_home(
        [pages.carousel_card("dup-game", "Dup Game")],
        {"dup-game": today.isoformat()},
    )
    emulator.serve_listing(
        1,
        [
            pages.listing_card("dup-game", "Dup Game", today),
            pages.listing_card("dup-game", "Dup Game", today),
            pages.listing_card("other-game", "Other Game", today),
        ],
    )

    result = collect_steps.call_collect_to_redis(
        site_researcher.service,
        "run-t008",
        today,
        days_back=1,
    )
    assert result.error is None
    assert result.summary["pages"] == 2
    assert result.summary["total_found"] == 4
    assert result.summary["last_page"] == 1
    pages_before = redis_steps.page_records_for_run("run-t008")
    assert [len(p.games) for p in pages_before] == [1, 3]

    started_at = datetime.now(timezone.utc)
    worker_result = site_researcher.collect_worker.process(
        "run-t008",
        today=today,
        started_at=started_at,
    )

    assert worker_result == {
        "research_id": worker_result["research_id"],
        "pages": 2,
        "total_found": 4,
        "unique_found": 2,
        "parse_errors_total": 0,
    }
    assert redis_steps.page_records() == []
    assert sorted(db_steps.game_slugs()) == ["dup-game", "other-game"]
    assert db_steps.reader.counts()["games"] == 2
    assert db_steps.collect_run_research_id("run-t008") == worker_result["research_id"]
    research = db_steps.research_json(worker_result["research_id"])
    assert research is not None
    assert len(research["day_game_ids"]) == 2
    assert len(research["new_in_research_ids"]) == 2
    assert len(research["new_in_db_ids"]) == 2


@qase.id(207)
def test_t048_pipeline_calls_worker_after_collect_and_continues_downstream(
    site_researcher,
    emulator,
    redis_steps,
    db_steps,
):
    today = _today()
    site_researcher.config["research"]["max_pages"] = 1
    emulator.serve_empty_home()
    emulator.serve_listing(
        1,
        [
            pages.listing_card("worker-one", "Worker One", today),
            pages.listing_card("worker-two", "Worker Two", today),
        ],
    )
    emulator.serve_default_games(["worker-one", "worker-two"])
    worker = RecordingWorker(site_researcher.collect_worker)
    site_researcher.collect_worker = worker
    recorder = PipelineRecorder(site_researcher)

    site_researcher.research_new_game("тест")

    assert recorder.method_names() == [
        "collect_to_redis",
        "process",
        "load_games_for_enrichment",
        "enrich_game_cards",
        "collect_comments",
        "analyze_comments",
    ]
    assert len(worker.results) == 1
    result = worker.results[0]
    assert result["pages"] == 2
    assert result["total_found"] == 2
    assert result["unique_found"] == 2
    assert result["parse_errors_total"] == 0
    assert redis_steps.page_records() == []
    research = db_steps.research_json(result["research_id"])
    assert research is not None
    assert research["unsuccess_ids"] == []
    assert len(research["day_game_ids"]) == 2
    assert len(research["new_in_research_ids"]) == 2
    assert db_steps.collect_run_research_id(site_researcher.rl.run_id) == result["research_id"]
    assert db_steps.counts()["games"] == 2


@qase.id(208)
def test_t049_worker_processes_accumulated_pages_with_current_run_and_dedup(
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
            pages.listing_card("old-only", "Old Only", today),
            pages.listing_card("shared-game", "Shared Game", today),
        ],
    )
    emulator.serve_listing_drop(2)
    old_result = collect_steps.call_collect_to_redis(
        site_researcher.service,
        "run-old-failed",
        today,
        days_back=1,
    )
    assert old_result.error is not None
    assert len(redis_steps.page_records_for_run("run-old-failed")) == 2

    emulator.clear()
    emulator.serve_empty_home()
    emulator.serve_listing(
        1,
        [
            pages.listing_card("shared-game", "Shared Game", today),
            pages.listing_card("fresh-game", "Fresh Game", today),
        ],
    )
    for slug in ("old-only", "shared-game", "fresh-game"):
        emulator.serve_game_page(slug)
    site_researcher.config["research"]["max_pages"] = 1
    worker = RecordingWorker(site_researcher.collect_worker)
    site_researcher.collect_worker = worker
    recorder = PipelineRecorder(site_researcher)

    site_researcher.research_new_game("тест")

    assert recorder.method_names() == [
        "collect_to_redis",
        "process",
        "load_games_for_enrichment",
        "enrich_game_cards",
        "collect_comments",
        "analyze_comments",
    ]
    result = worker.results[0]
    assert result["pages"] == 4
    assert result["total_found"] == 4
    assert result["unique_found"] == 3
    assert result["parse_errors_total"] == 0
    assert redis_steps.page_records() == []
    assert sorted(db_steps.game_slugs()) == ["fresh-game", "old-only", "shared-game"]
    assert db_steps.collect_run_research_id(site_researcher.rl.run_id) == result["research_id"]
    assert db_steps.collect_run_research_id("run-old-failed") is None
    research = db_steps.research_json(result["research_id"])
    assert research is not None
    assert len(research["day_game_ids"]) == 3
    assert len(research["new_in_research_ids"]) == 3


@qase.id(209)
def test_t050_worker_registration_error_keeps_pages_and_stops_pipeline(
    site_researcher,
    emulator,
    redis_steps,
    collect_steps,
    db_steps,
):
    today = _today()
    site_researcher.config["research"]["max_pages"] = 1
    emulator.serve_empty_home()
    emulator.serve_listing(1, [pages.listing_card("reg-game", "Reg Game", today)])
    worker = RecordingWorker(site_researcher.collect_worker)
    site_researcher.collect_worker = worker
    recorder = PipelineRecorder(site_researcher)

    def fail_registration(*args, **kwargs):
        raise RuntimeError("registration failed")

    site_researcher.collect_worker.registration_service.save_completed_run = fail_registration

    result = collect_steps.call_research_new_game(site_researcher)

    assert result.error is not None
    assert "registration failed" in str(result.error)
    assert recorder.method_names() == ["collect_to_redis", "process"]
    assert len(worker.calls) == 1
    assert worker.results == []
    records = redis_steps.page_records_for_run(site_researcher.rl.run_id)
    assert [(r.source, r.page) for r in records] == [
        ("carousel", 0),
        ("listing", 1),
    ]
    assert db_steps.counts()["researches"] == 0
    assert db_steps.counts()["collect_runs"] == 0
    assert db_steps.counts()["games"] == 0
    failed = [
        kwargs
        for event_type, kwargs in site_researcher.rl.events
        if event_type == "run.failed"
    ]
    assert len(failed) == 1
    assert failed[0]["status"] == "failed"


@qase.id(210)
def test_t051_fatal_collection_error_worker_exits_1_and_deletes_own_lock(
    new_game_config,
    emulator,
    redis_steps,
    worker_steps,
    db_steps,
    redis_admin,
):
    today = _today()
    new_game_config["research"]["max_pages"] = 1
    new_game_config["redis"]["run_initial_ttl_seconds"] = 30.0
    emulator.serve_empty_home()
    emulator.serve_listing_error(503, page=1)
    process = worker_steps.start(
        extra_args=[
            "--initial-ttl",
            "30",
            "--ttl",
            "2",
            "--heartbeat-interval",
            "0.5",
        ]
    )
    code = worker_steps.wait(process, timeout=35.0)

    assert code == 1, process.stderr
    error_text = worker_steps.read_error_log()
    assert "research_worker failed" in error_text
    assert "research_new_game failed" in error_text
    assert redis_steps.run_lock_exists() is False
    assert redis_steps.forbidden_keys() == []
    assert redis_steps.markers() == []
    records = redis_steps.page_records()
    assert [(r.source, r.page) for r in records] == [("carousel", 0)]
    assert db_steps.counts()["researches"] == 0
    assert db_steps.counts()["collect_runs"] == 0
    assert db_steps.counts()["games"] == 0
