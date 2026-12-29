from __future__ import annotations

import json
from datetime import datetime, timezone

import pytest
from qase.pytest import qase

from tests.integration.new_game.data import expected, pages, records
from tests.integration.new_game.steps.collect_steps import PipelineRecorder


pytestmark = [pytest.mark.integration, pytest.mark.new_game]


def _today():
    return datetime.now(timezone.utc).date()


@qase.id(202)
def test_t043_normal_page_record_shape_and_no_state_cursor(
    site_researcher,
    emulator,
    redis_steps,
    collect_steps,
):
    today = _today()
    site_researcher.config["research"]["max_pages"] = 1
    emulator.serve_empty_home()
    emulator.serve_listing(1, [pages.listing_card("normal-game", "Normal Game", today)])

    result = collect_steps.call_collect_to_redis(
        site_researcher.service,
        "run-t043",
        today,
        days_back=1,
    )

    assert result.error is None
    page_records = redis_steps.page_records()
    assert len(page_records) == 2
    for page in page_records:
        assert page.has_error_field is False
        assert page.error is None
        assert isinstance(page.parse_errors, list)
        assert page.parse_errors == []
        assert isinstance(json.loads(page.fields["parse_errors"]), list)
    assert result.summary == {
        "run_id": "run-t043",
        "pages": 2,
        "total_found": 1,
        "parse_errors_total": 0,
        "last_page": 1,
    }
    assert records.summarize_pages(page_records) == {
        "pages": 2,
        "total_found": 1,
        "parse_errors_total": 0,
        "last_page": 1,
    }
    assert redis_steps.keys() == ["research:collect"]
    assert not any("state" in key or "cursor" in key for key in redis_steps.keys())


@qase.id(203)
def test_t044_success_summary_matches_pages_and_worker_called_after_collect(
    site_researcher,
    emulator,
    redis_steps,
    collect_steps,
    db_steps,
):
    today = _today()
    site_researcher.config["research"]["max_pages"] = 1
    emulator.serve_empty_home()
    emulator.serve_listing(
        1,
        [
            pages.listing_card("pipeline-one", "Pipeline One", today),
            pages.listing_card("pipeline-two", "Pipeline Two", today),
        ],
    )
    emulator.serve_default_games(["pipeline-one", "pipeline-two"])

    recorder = PipelineRecorder(site_researcher)
    snapshot: dict[str, object] = {}
    original_process = site_researcher.collect_worker.process

    def snapshot_process(run_id, **kwargs):
        snapshot["pages"] = redis_steps.page_records_for_run(run_id)
        return original_process(run_id, **kwargs)

    site_researcher.collect_worker.process = snapshot_process

    started_at = datetime.now(timezone.utc)
    outcome = site_researcher.collect_new_games(
        "run-t044",
        today,
        started_at,
        days_back=1,
    )

    assert recorder.method_names()[:2] == ["collect_to_redis", "process"]
    snapshot_pages = snapshot["pages"]
    assert isinstance(snapshot_pages, list)
    assert outcome["summary"] == {
        "run_id": "run-t044",
        "pages": 2,
        "total_found": 2,
        "parse_errors_total": 0,
        "last_page": 1,
    }
    assert records.summarize_pages(snapshot_pages) == {
        "pages": 2,
        "total_found": 2,
        "parse_errors_total": 0,
        "last_page": 1,
    }
    assert outcome["worker_result"]["pages"] == 2
    assert outcome["worker_result"]["total_found"] == 2
    assert outcome["worker_result"]["unique_found"] == 2
    assert outcome["worker_result"]["parse_errors_total"] == 0
    assert outcome["research_id"] == outcome["worker_result"]["research_id"]
    assert redis_steps.page_records() == []
    assert db_steps.collect_run_research_id("run-t044") == outcome["research_id"]
    assert sorted(db_steps.game_slugs()) == ["pipeline-one", "pipeline-two"]


@qase.id(204)
def test_t045_error_field_only_on_problem_page_and_parse_errors_always_list(
    site_researcher,
    emulator,
    redis_steps,
    collect_steps,
):
    today = _today()
    site_researcher.config["research"]["max_pages"] = 1
    emulator.serve_home_drop()
    emulator.serve_listing(
        1,
        [
            pages.listing_card("valid-record", "Valid Record", today),
            pages.listing_card("broken-record", "Broken Record", include_date=False),
        ],
    )

    result = collect_steps.call_collect_to_redis(
        site_researcher.service,
        "run-t045",
        today,
        days_back=1,
    )

    assert result.error is None
    assert result.summary["parse_errors_total"] == 1
    page_records = redis_steps.page_records()
    carousel = next(p for p in page_records if p.source == "carousel")
    listing = next(p for p in page_records if p.source == "listing")
    assert carousel.has_error_field is True
    assert carousel.error is not None
    assert listing.has_error_field is False
    assert listing.error is None
    for page in page_records:
        raw = json.loads(page.fields["parse_errors"])
        assert isinstance(raw, list)
    assert listing.parse_errors[0]["reason"] == "missing_release_date"
    assert carousel.parse_errors == []


@qase.id(205)
def test_t046_summary_fields_utc_collected_at_and_no_state_hash(
    site_researcher,
    emulator,
    redis_steps,
    collect_steps,
):
    today = _today()
    site_researcher.config["research"]["max_pages"] = 1
    emulator.serve_empty_home()
    emulator.serve_listing(1, [pages.listing_card("utc-game", "UTC Game", today)])

    run_id = "run-t046"
    result = collect_steps.call_collect_to_redis(
        site_researcher.service,
        run_id,
        today,
        days_back=1,
    )

    assert result.error is None
    assert expected.summary_shape_matches(result.summary) is True
    assert set(result.summary) == {
        "run_id",
        "pages",
        "total_found",
        "parse_errors_total",
        "last_page",
    }
    for page in redis_steps.page_records_for_run(run_id):
        assert expected.is_utc_z(page.collected_at), page.collected_at
    keys = redis_steps.keys()
    assert redis_steps.forbidden_keys(run_id) == []
    assert not any(
        today.isoformat() in key or "days_back" in key or "ttl" in key.lower()
        for key in keys
    )
    assert "research:run" not in keys
    assert f"research:run:{run_id}" not in keys


@qase.id(211)
def test_t052_no_markers_or_state_hash_on_success_and_error(
    site_researcher,
    emulator,
    redis_steps,
    collect_steps,
):
    today = _today()
    site_researcher.config["research"]["max_pages"] = 1
    emulator.serve_empty_home()
    emulator.serve_listing(1, [pages.listing_card("ok-game", "OK Game", today)])

    success = collect_steps.call_collect_to_redis(
        site_researcher.service,
        "run-t052-ok",
        today,
        days_back=1,
    )
    assert success.error is None
    assert success.summary is not None
    assert redis_steps.forbidden_keys("run-t052-ok") == []
    assert redis_steps.markers() == []
    assert all(entry.get("kind") == "page" for entry in redis_steps.raw_stream_entries())

    emulator.serve_listing_drop(1)
    failure = collect_steps.call_collect_to_redis(
        site_researcher.service,
        "run-t052-fail",
        today,
        days_back=1,
    )
    assert failure.error is not None
    assert failure.summary is None
    assert redis_steps.forbidden_keys("run-t052-fail") == []
    assert redis_steps.markers() == []
    assert all(entry.get("kind") == "page" for entry in redis_steps.raw_stream_entries())
    assert redis_steps.keys() == ["research:collect"]
