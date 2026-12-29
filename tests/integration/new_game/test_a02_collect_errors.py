from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pytest
from qase.pytest import qase

from tests.integration.new_game.data import pages
from tests.integration.new_game.steps.collect_steps import RecordingWorker


pytestmark = [pytest.mark.integration, pytest.mark.new_game]


def _today():
    return datetime.now(timezone.utc).date()


def _failed_pipeline(site_researcher, collect_steps):
    worker = RecordingWorker(site_researcher.collect_worker)
    site_researcher.collect_worker = worker
    result = collect_steps.call_research_new_game(site_researcher)
    run_id = site_researcher.rl.run_id
    return result, worker, run_id


def _assert_run_failed(site_researcher, result, worker):
    assert result.error is not None
    assert worker.calls == []
    failed = [
        kwargs
        for event_type, kwargs in site_researcher.rl.events
        if event_type == "run.failed"
    ]
    assert len(failed) == 1
    assert failed[0]["status"] == "failed"
    assert failed[0]["level"] == "error"
    assert any("research_new_game failed" in message for message in site_researcher.rl.errors)


@qase.id(184)
def test_t025_network_error_on_listing_page_one_stops_pipeline(
    site_researcher,
    emulator,
    redis_steps,
    collect_steps,
    db_steps,
):
    emulator.serve_empty_home()
    emulator.serve_listing_drop(1)

    result, worker, run_id = _failed_pipeline(site_researcher, collect_steps)

    assert result.error is not None
    assert "collect failed at page 1" in str(result.error)
    _assert_run_failed(site_researcher, result, worker)
    records = redis_steps.page_records_for_run(run_id)
    assert [(r.source, r.page) for r in records] == [("carousel", 0)]
    assert db_steps.counts()["researches"] == 0
    assert db_steps.counts()["games"] == 0


@qase.id(185)
def test_t026_network_error_on_listing_page_two_keeps_early_pages(
    site_researcher,
    emulator,
    redis_steps,
    collect_steps,
    db_steps,
):
    today = _today()
    emulator.serve_empty_home()
    emulator.serve_listing(1, [pages.listing_card("page-one-game", "Page One Game", today)])
    emulator.serve_listing_drop(2)

    result, worker, run_id = _failed_pipeline(site_researcher, collect_steps)

    assert result.error is not None
    assert "collect failed at page 2" in str(result.error)
    _assert_run_failed(site_researcher, result, worker)
    records = redis_steps.page_records_for_run(run_id)
    assert [(r.source, r.page) for r in records] == [
        ("carousel", 0),
        ("listing", 1),
    ]
    assert records[1].slugs == ["page-one-game"]
    assert db_steps.counts()["researches"] == 0


@qase.id(186)
def test_t027_carousel_network_error_writes_page_error_and_continues_listing(
    site_researcher,
    emulator,
    redis_steps,
    collect_steps,
):
    today = _today()
    site_researcher.config["research"]["max_pages"] = 1
    emulator.serve_home_drop()
    emulator.serve_listing(1, [pages.listing_card("listing-good", "Listing Good", today)])

    result = collect_steps.call_collect_to_redis(
        site_researcher.service,
        "run-t027",
        today,
        days_back=1,
    )

    assert result.error is None
    assert result.summary == {
        "run_id": "run-t027",
        "pages": 2,
        "total_found": 1,
        "parse_errors_total": 0,
        "last_page": 1,
    }
    carousel = redis_steps.page_by_source("carousel", 0)[0]
    assert carousel.games == []
    assert carousel.error is not None
    assert carousel.has_error_field is True
    assert carousel.parse_errors == []
    listing = redis_steps.page_by_source("listing", 1)[0]
    assert listing.slugs == ["listing-good"]
    assert listing.has_error_field is False
    assert listing.error is None


def _run_http_error_case(site_researcher, emulator, redis_steps, collect_steps, db_steps, status):
    site_researcher.config["http"]["request_attempts"] = 3
    site_researcher.mc.request_attempts = 3
    emulator.serve_empty_home()
    emulator.serve_listing_error(status)
    result, worker, run_id = _failed_pipeline(site_researcher, collect_steps)

    assert result.error is not None
    assert str(status) in str(result.error)
    assert "failed after 3 attempts" in str(result.error)
    _assert_run_failed(site_researcher, result, worker)
    assert emulator.count_listing_page(1) == 3
    records = redis_steps.page_records_for_run(run_id)
    assert [(r.source, r.page) for r in records] == [("carousel", 0)]
    assert db_steps.counts()["researches"] == 0


@qase.id(187)
def test_t028_http_403_on_listing_stops_pipeline(
    site_researcher, emulator, redis_steps, collect_steps, db_steps
):
    _run_http_error_case(site_researcher, emulator, redis_steps, collect_steps, db_steps, 403)


@qase.id(188)
def test_t029_http_422_on_listing_stops_pipeline(
    site_researcher, emulator, redis_steps, collect_steps, db_steps
):
    _run_http_error_case(site_researcher, emulator, redis_steps, collect_steps, db_steps, 422)


@qase.id(189)
def test_t030_http_429_on_listing_stops_pipeline(
    site_researcher, emulator, redis_steps, collect_steps, db_steps
):
    _run_http_error_case(site_researcher, emulator, redis_steps, collect_steps, db_steps, 429)


@qase.id(190)
def test_t031_http_5xx_on_listing_stops_pipeline(
    site_researcher, emulator, redis_steps, collect_steps, db_steps
):
    _run_http_error_case(site_researcher, emulator, redis_steps, collect_steps, db_steps, 503)


@qase.id(191)
def test_t032_metacritic_fully_unavailable_keeps_carousel_error_page(
    site_researcher,
    emulator,
    redis_steps,
    collect_steps,
):
    emulator.serve_home_drop()
    emulator.serve_listing_drop(1)

    result, worker, run_id = _failed_pipeline(site_researcher, collect_steps)

    assert result.error is not None
    assert "collect failed at page 1" in str(result.error)
    _assert_run_failed(site_researcher, result, worker)
    records = redis_steps.page_records_for_run(run_id)
    assert [(r.source, r.page) for r in records] == [("carousel", 0)]
    assert records[0].error is not None
    assert records[0].games == []


def _run_cards_not_found_case(site_researcher, emulator, redis_steps, collect_steps, body):
    emulator.serve_empty_home()
    emulator.serve_listing_html(1, body)
    result, worker, run_id = _failed_pipeline(site_researcher, collect_steps)

    assert result.error is not None
    assert "cards_not_found" in str(result.error)
    _assert_run_failed(site_researcher, result, worker)
    records = redis_steps.page_records_for_run(run_id)
    assert [(r.source, r.page) for r in records] == [
        ("carousel", 0),
        ("listing", 1),
    ]
    listing = records[1]
    assert listing.games == []
    assert listing.error == "cards_not_found"
    assert listing.parse_errors == [{"scope": "page", "reason": "cards_not_found"}]


@qase.id(192)
def test_t033_empty_listing_html_is_fatal_cards_not_found(
    site_researcher,
    emulator,
    redis_steps,
    collect_steps,
):
    _run_cards_not_found_case(
        site_researcher,
        emulator,
        redis_steps,
        collect_steps,
        pages.empty_listing_html(),
    )


@qase.id(193)
def test_t034_broken_listing_html_is_fatal_cards_not_found(
    site_researcher,
    emulator,
    redis_steps,
    collect_steps,
):
    _run_cards_not_found_case(
        site_researcher,
        emulator,
        redis_steps,
        collect_steps,
        pages.broken_html(),
    )
