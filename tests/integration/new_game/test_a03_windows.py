from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone

import pytest
from qase.pytest import qase

from tests.integration.new_game.data import records


pytestmark = [pytest.mark.integration, pytest.mark.new_game]


def _today() -> datetime.date:
    return datetime.now(timezone.utc).date()


@qase.id(163)
def test_t004_days_back_two_window_boundaries(
    site_researcher,
    emulator,
    redis_steps,
    collect_steps,
):
    today = _today()
    yesterday = today - timedelta(days=1)
    day_before = today - timedelta(days=2)
    tomorrow = today + timedelta(days=1)
    old_game = today - timedelta(days=30)

    emulator.serve_empty_home()
    page1 = [
        records.listing_game("today-game", "Today Game", today, base_url=site_researcher.mc.base_url),
        records.listing_game("yesterday-game", "Yesterday Game", yesterday, base_url=site_researcher.mc.base_url),
        records.listing_game("day-before-game", "Day Before Game", day_before, base_url=site_researcher.mc.base_url),
        records.listing_game("tomorrow-game", "Tomorrow Game", tomorrow, base_url=site_researcher.mc.base_url),
    ]
    cards1 = [
        # строим карточки напрямую, чтобы покрыть отсутствие даты
    ]
    from tests.integration.new_game.data import pages

    cards1 = [
        pages.listing_card("today-game", "Today Game", today),
        pages.listing_card("yesterday-game", "Yesterday Game", yesterday),
        pages.listing_card("day-before-game", "Day Before Game", day_before),
        pages.listing_card("tomorrow-game", "Tomorrow Game", tomorrow),
        pages.listing_card("no-date-game", "No Date Game", include_date=False),
    ]
    emulator.serve_listing(1, cards1)
    emulator.serve_listing(2, [pages.listing_card("old-game", "Old Game", old_game)])

    run_id = "run-t004"
    result = collect_steps.call_collect_to_redis(
        site_researcher.service,
        run_id,
        today,
        days_back=2,
    )

    assert result.error is None
    summary = result.summary
    assert summary["run_id"] == run_id
    assert summary["pages"] == 3
    assert summary["total_found"] == 2
    assert summary["parse_errors_total"] == 1
    assert summary["last_page"] == 2

    page_records = redis_steps.page_records_for_run(run_id)
    assert [r.source for r in page_records] == ["carousel", "listing", "listing"]
    listed = page_records[1]
    assert listed.page == 1
    assert [g["slug"] for g in listed.games] == ["today-game", "yesterday-game"]
    assert [g["release_date_list"] for g in listed.games] == [
        today.isoformat(),
        yesterday.isoformat(),
    ]
    assert page_records[2].games == []
    assert records.summarize_pages(page_records) == {
        "pages": 3,
        "total_found": 2,
        "parse_errors_total": 1,
        "last_page": 2,
    }
    assert any(
        item["reason"] == "missing_release_date"
        for item in listed.parse_errors
    )


@qase.id(164)
def test_t005_days_back_one_only_today(
    site_researcher,
    emulator,
    redis_steps,
    collect_steps,
):
    today = _today()
    yesterday = today - timedelta(days=1)
    old_game = today - timedelta(days=10)
    emulator.serve_empty_home()
    emulator.serve_listing(
        1,
        [
            pages_listing("today-one", "Today One", today),
            pages_listing("yesterday-one", "Yesterday One", yesterday),
        ],
    )
    emulator.serve_listing(2, [pages_listing("old-one", "Old One", old_game)])

    result = collect_steps.call_collect_to_redis(
        site_researcher.service,
        "run-t005",
        today,
        days_back=1,
    )

    assert result.error is None
    summary = result.summary
    assert summary["total_found"] == 1
    assert summary["last_page"] == 2
    listed = redis_steps.page_by_source("listing", 1)[0]
    assert [g["slug"] for g in listed.games] == ["today-one"]


def pages_listing(slug: str, title: str, release_date):
    from tests.integration.new_game.data import pages

    return pages.listing_card(slug, title, release_date)


@qase.id(165)
def test_t006_empty_window_page_completes_pagination_successfully(
    site_researcher,
    emulator,
    redis_steps,
    collect_steps,
):
    today = _today()
    old_game = today - timedelta(days=5)
    future_game = today + timedelta(days=5)
    emulator.serve_empty_home()
    emulator.serve_listing(
        1,
        [
            pages_listing("old-game", "Old Game", old_game),
            pages_listing("future-game", "Future Game", future_game),
        ],
    )

    result = collect_steps.call_collect_to_redis(
        site_researcher.service,
        "run-t006",
        today,
        days_back=1,
    )

    assert result.error is None
    assert result.summary == {
        "run_id": "run-t006",
        "pages": 2,
        "total_found": 0,
        "parse_errors_total": 0,
        "last_page": 1,
    }
    listed = redis_steps.page_by_source("listing", 1)[0]
    assert listed.games == []
    assert listed.parse_errors == []
    assert listed.error is None
    assert emulator.count_listing_page(2) == 0


@qase.id(166)
def test_t007_max_pages_stops_and_reports_last_page(
    site_researcher,
    emulator,
    redis_steps,
    collect_steps,
):
    today = _today()
    site_researcher.config["research"]["max_pages"] = 2
    emulator.serve_empty_home()
    emulator.serve_listing(1, [pages_listing("g1", "G1", today)])
    emulator.serve_listing(2, [pages_listing("g2", "G2", today)])
    emulator.serve_listing(3, [pages_listing("g3", "G3", today)])

    result = collect_steps.call_collect_to_redis(
        site_researcher.service,
        "run-t007",
        today,
        days_back=1,
    )

    assert result.error is None
    assert result.summary == {
        "run_id": "run-t007",
        "pages": 3,
        "total_found": 2,
        "parse_errors_total": 0,
        "last_page": 2,
    }
    assert emulator.count_listing_page(1) == 1
    assert emulator.count_listing_page(2) == 1
    assert emulator.count_listing_page(3) == 0
    records_items = redis_steps.page_records_for_run("run-t007")
    assert [r.page for r in records_items if r.source == "listing"] == [1, 2]
