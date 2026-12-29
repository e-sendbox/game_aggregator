from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pytest
from qase.pytest import qase

from tests.integration.new_game.data import pages, records


pytestmark = [pytest.mark.integration, pytest.mark.new_game]


def _today():
    return datetime.now(timezone.utc).date()


def _prepare(site_researcher, emulator):
    site_researcher.config["research"]["max_pages"] = 1
    emulator.serve_empty_home()


@qase.id(168)
def test_t009_full_listing_card_payload_and_page_record(
    site_researcher,
    emulator,
    redis_steps,
    collect_steps,
):
    today = _today()
    _prepare(site_researcher, emulator)
    emulator.serve_listing(
        1,
        [
            pages.listing_card(
                "full-card",
                "Full Card",
                today,
                cover_url="https://img.test/full.jpg",
                description="Full description",
            )
        ],
    )

    result = collect_steps.call_collect_to_redis(
        site_researcher.service,
        "run-t009",
        today,
        days_back=1,
    )

    assert result.error is None
    assert result.summary == {
        "run_id": "run-t009",
        "pages": 2,
        "total_found": 1,
        "parse_errors_total": 0,
        "last_page": 1,
    }
    page = redis_steps.page_by_source("listing", 1)[0]
    expected = records.listing_game(
        "full-card",
        "Full Card",
        today,
        base_url=site_researcher.mc.base_url,
        cover_url="https://img.test/full.jpg",
        description="Full description",
    )
    assert page.games == [expected]
    assert page.fields["kind"] == "page"
    assert page.fields["run_id"] == "run-t009"
    assert page.fields["source"] == "listing"
    assert page.fields["page"] == "1"
    assert page.parse_errors == []
    assert page.error is None
    assert records.summarize_pages(redis_steps.page_records()) == {
        "pages": 2,
        "total_found": 1,
        "parse_errors_total": 0,
        "last_page": 1,
    }


@qase.id(169)
def test_t010_listing_card_without_optional_fields_gets_nulls(
    site_researcher,
    emulator,
    redis_steps,
    collect_steps,
):
    today = _today()
    _prepare(site_researcher, emulator)
    emulator.serve_listing(
        1,
        [
            pages.listing_card(
                "minimal-card",
                "Minimal Card",
                today,
                include_cover=False,
                include_description=False,
            )
        ],
    )

    result = collect_steps.call_collect_to_redis(
        site_researcher.service,
        "run-t010",
        today,
        days_back=1,
    )

    assert result.error is None
    page = redis_steps.page_by_source("listing", 1)[0]
    assert page.parse_errors == []
    assert page.games == [
        records.listing_game(
            "minimal-card",
            "Minimal Card",
            today,
            base_url=site_researcher.mc.base_url,
            cover_url=None,
            description=None,
        )
    ]
    assert page.games[0]["cover_url"] is None
    assert page.games[0]["description"] is None
    assert result.summary["parse_errors_total"] == 0


@qase.id(170)
def test_t011_empty_or_broken_optional_fields_become_nulls(
    site_researcher,
    emulator,
    redis_steps,
    collect_steps,
):
    today = _today()
    _prepare(site_researcher, emulator)
    emulator.serve_listing(
        1,
        [
            pages.listing_card(
                "broken-cover",
                "Broken Cover",
                today,
                cover_src="javascript:alert(1)",
                description_text="   ",
            ),
            pages.listing_card(
                "empty-cover",
                "Empty Cover",
                today,
                cover_src="",
                description_text="Valid description",
            ),
        ],
    )

    result = collect_steps.call_collect_to_redis(
        site_researcher.service,
        "run-t011",
        today,
        days_back=1,
    )

    assert result.error is None
    page = redis_steps.page_by_source("listing", 1)[0]
    assert page.parse_errors == []
    by_slug = {g["slug"]: g for g in page.games}
    assert by_slug["broken-cover"]["cover_url"] is None
    assert by_slug["broken-cover"]["description"] is None
    assert by_slug["empty-cover"]["cover_url"] is None
    assert by_slug["empty-cover"]["description"] == "Valid description"
    assert result.summary["parse_errors_total"] == 0


@qase.id(171)
def test_t012_card_without_title_gives_missing_title_and_keeps_valid(
    site_researcher,
    emulator,
    redis_steps,
    collect_steps,
):
    today = _today()
    _prepare(site_researcher, emulator)
    emulator.serve_listing(
        1,
        [
            pages.listing_card("valid-one", "Valid One", today),
            pages.listing_card("no-title", "No Title", today, include_title=False),
        ],
    )

    result = collect_steps.call_collect_to_redis(
        site_researcher.service,
        "run-t012",
        today,
        days_back=1,
    )

    assert result.error is None
    page = redis_steps.page_by_source("listing", 1)[0]
    assert [g["slug"] for g in page.games] == ["valid-one"]
    assert [e["reason"] for e in page.parse_errors] == ["missing_title"]
    assert page.parse_errors[0]["index"] == 1
    assert result.summary["total_found"] == 1
    assert result.summary["parse_errors_total"] == 1


@qase.id(172)
def test_t013_empty_title_gives_empty_title_and_skips_card(
    site_researcher,
    emulator,
    redis_steps,
    collect_steps,
):
    today = _today()
    _prepare(site_researcher, emulator)
    emulator.serve_listing(
        1,
        [
            pages.listing_card("valid-two", "Valid Two", today),
            pages.listing_card("empty-title", "Empty Title", today, title_text=""),
        ],
    )

    result = collect_steps.call_collect_to_redis(
        site_researcher.service,
        "run-t013",
        today,
        days_back=1,
    )

    assert result.error is None
    page = redis_steps.page_by_source("listing", 1)[0]
    assert [g["slug"] for g in page.games] == ["valid-two"]
    assert page.parse_errors == [
        {
            "scope": "card",
            "reason": "empty_title",
            "index": 1,
            "href": "/game/empty-title/",
            "slug": "empty-title",
        }
    ]


@qase.id(173)
def test_t014_invalid_slug_gives_invalid_slug_and_skips_card(
    site_researcher,
    emulator,
    redis_steps,
    collect_steps,
):
    today = _today()
    _prepare(site_researcher, emulator)
    emulator.serve_listing(
        1,
        [
            pages.listing_card("valid-three", "Valid Three", today),
            pages.listing_card(
                "bad slug",
                "Bad Slug",
                today,
                href="/game/Bad Slug/",
            ),
        ],
    )

    result = collect_steps.call_collect_to_redis(
        site_researcher.service,
        "run-t014",
        today,
        days_back=1,
    )

    assert result.error is None
    page = redis_steps.page_by_source("listing", 1)[0]
    assert [g["slug"] for g in page.games] == ["valid-three"]
    assert page.parse_errors == [
        {
            "scope": "card",
            "reason": "invalid_slug",
            "index": 1,
            "href": "/game/Bad Slug/",
        }
    ]


@qase.id(174)
def test_t015_missing_release_date_gives_missing_release_date(
    site_researcher,
    emulator,
    redis_steps,
    collect_steps,
):
    today = _today()
    _prepare(site_researcher, emulator)
    emulator.serve_listing(
        1,
        [
            pages.listing_card("valid-four", "Valid Four", today),
            pages.listing_card("no-date", "No Date", include_date=False),
        ],
    )

    result = collect_steps.call_collect_to_redis(
        site_researcher.service,
        "run-t015",
        today,
        days_back=1,
    )

    assert result.error is None
    page = redis_steps.page_by_source("listing", 1)[0]
    assert [g["slug"] for g in page.games] == ["valid-four"]
    assert page.parse_errors[0]["reason"] == "missing_release_date"
    assert page.parse_errors[0]["slug"] == "no-date"


@qase.id(175)
def test_t016_invalid_release_date_gives_invalid_release_date(
    site_researcher,
    emulator,
    redis_steps,
    collect_steps,
):
    today = _today()
    _prepare(site_researcher, emulator)
    emulator.serve_listing(
        1,
        [
            pages.listing_card("valid-five", "Valid Five", today),
            pages.listing_card(
                "bad-date",
                "Bad Date",
                today,
                date_text="Not a date",
            ),
        ],
    )

    result = collect_steps.call_collect_to_redis(
        site_researcher.service,
        "run-t016",
        today,
        days_back=1,
    )

    assert result.error is None
    page = redis_steps.page_by_source("listing", 1)[0]
    assert [g["slug"] for g in page.games] == ["valid-five"]
    assert page.parse_errors[0]["reason"] == "invalid_release_date"
    assert page.parse_errors[0]["slug"] == "bad-date"


@qase.id(176)
def test_t017_mixed_page_keeps_valid_and_records_all_parse_errors(
    site_researcher,
    emulator,
    redis_steps,
    collect_steps,
):
    today = _today()
    _prepare(site_researcher, emulator)
    emulator.serve_listing(
        1,
        [
            pages.listing_card("valid-six", "Valid Six", today),
            pages.listing_card("no-title", "No Title", today, include_title=False),
            pages.listing_card("empty-title", "Empty Title", today, title_text=""),
            pages.listing_card("bad-slug", "Bad Slug", today, href="/game/bad slug/"),
            pages.listing_card("no-date", "No Date", include_date=False),
            pages.listing_card("bad-date", "Bad Date", today, date_text="invalid"),
        ],
    )

    result = collect_steps.call_collect_to_redis(
        site_researcher.service,
        "run-t017",
        today,
        days_back=1,
    )

    assert result.error is None
    page = redis_steps.page_by_source("listing", 1)[0]
    assert [g["slug"] for g in page.games] == ["valid-six"]
    reasons = [error["reason"] for error in page.parse_errors]
    assert reasons == [
        "missing_title",
        "empty_title",
        "invalid_slug",
        "missing_release_date",
        "invalid_release_date",
    ]
    assert [error["index"] for error in page.parse_errors] == [1, 2, 3, 4, 5]
    assert result.summary["total_found"] == 1
    assert result.summary["parse_errors_total"] == 5
    assert records.summarize_pages(redis_steps.page_records()) == {
        "pages": 2,
        "total_found": 1,
        "parse_errors_total": 5,
        "last_page": 1,
    }


@qase.id(177)
def test_t018_all_cards_broken_gives_empty_games_and_success(
    site_researcher,
    emulator,
    redis_steps,
    collect_steps,
):
    today = _today()
    _prepare(site_researcher, emulator)
    emulator.serve_listing(
        1,
        [
            pages.listing_card("no-title", "No Title", today, include_title=False),
            pages.listing_card("empty-title", "Empty Title", today, title_text=""),
            pages.listing_card("bad-slug", "Bad Slug", today, href="/game/bad slug/"),
            pages.listing_card("no-date", "No Date", include_date=False),
            pages.listing_card("bad-date", "Bad Date", today, date_text="invalid"),
        ],
    )

    result = collect_steps.call_collect_to_redis(
        site_researcher.service,
        "run-t018",
        today,
        days_back=1,
    )

    assert result.error is None
    page = redis_steps.page_by_source("listing", 1)[0]
    assert page.games == []
    assert page.error is None
    assert len(page.parse_errors) == 5
    assert all(error["scope"] == "card" for error in page.parse_errors)
    assert result.summary == {
        "run_id": "run-t018",
        "pages": 2,
        "total_found": 0,
        "parse_errors_total": 5,
        "last_page": 1,
    }
    assert emulator.count_listing_page(2) == 0
