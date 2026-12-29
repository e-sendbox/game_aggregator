from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pytest
from qase.pytest import qase

from tests.integration.new_game.data import expected, pages, records


pytestmark = [pytest.mark.integration, pytest.mark.new_game]


def _today():
    return datetime.now(timezone.utc).date()


def _serve_stop_listing(emulator, today):
    emulator.serve_listing(
        1,
        [pages.listing_card("old-stop", "Old Stop", today - timedelta(days=30))],
    )


@qase.id(178)
def test_t019_valid_carousel_reads_dates_from_nuxt(
    site_researcher,
    emulator,
    redis_steps,
    collect_steps,
):
    today = _today()
    emulator.serve_home(
        [
            pages.carousel_card("carousel-one", "Carousel One", cover_url="https://img.test/c1.jpg"),
            pages.carousel_card("carousel-two", "Carousel Two", cover_url="https://img.test/c2.jpg"),
        ],
        {
            "carousel-one": today.isoformat(),
            "carousel-two": (today - timedelta(days=1)).isoformat(),
        },
    )
    _serve_stop_listing(emulator, today)

    result = collect_steps.call_collect_to_redis(
        site_researcher.service,
        "run-t019",
        today,
        days_back=1,
    )

    assert result.error is None
    assert result.summary == {
        "run_id": "run-t019",
        "pages": 2,
        "total_found": 2,
        "parse_errors_total": 0,
        "last_page": 1,
    }
    page = redis_steps.page_by_source("carousel", 0)[0]
    assert page.fields["kind"] == "page"
    assert page.fields["source"] == "carousel"
    assert page.fields["page"] == "0"
    assert expected.is_utc_z(page.collected_at)
    assert page.parse_errors == []
    assert page.error is None
    assert page.games == [
        records.carousel_game(
            "carousel-one",
            "Carousel One",
            today,
            base_url=site_researcher.mc.base_url,
            cover_url="https://img.test/c1.jpg",
        ),
        records.carousel_game(
            "carousel-two",
            "Carousel Two",
            today - timedelta(days=1),
            base_url=site_researcher.mc.base_url,
            cover_url="https://img.test/c2.jpg",
        ),
    ]
    assert records.summarize_pages(redis_steps.page_records()) == {
        "pages": 2,
        "total_found": 2,
        "parse_errors_total": 0,
        "last_page": 1,
    }


@qase.id(179)
def test_t020_carousel_card_without_date_saved_with_null(
    site_researcher,
    emulator,
    redis_steps,
    collect_steps,
):
    today = _today()
    emulator.serve_home(
        [pages.carousel_card("no-date-carousel", "No Date Carousel")],
        {},
    )
    _serve_stop_listing(emulator, today)

    result = collect_steps.call_collect_to_redis(
        site_researcher.service,
        "run-t020",
        today,
        days_back=1,
    )

    assert result.error is None
    page = redis_steps.page_by_source("carousel", 0)[0]
    assert page.games == [
        records.carousel_game(
            "no-date-carousel",
            "No Date Carousel",
            None,
            base_url=site_researcher.mc.base_url,
        )
    ]
    assert page.games[0]["release_date_list"] is None
    assert page.parse_errors == [
        {
            "scope": "card",
            "reason": "missing_release_date",
            "index": 0,
            "href": "/game/no-date-carousel/",
            "slug": "no-date-carousel",
        }
    ]
    assert result.summary["total_found"] == 1
    assert result.summary["parse_errors_total"] == 1
    assert result.summary["last_page"] == 1


@qase.id(180)
def test_t021_carousel_invalid_date_saved_with_null_and_error(
    site_researcher,
    emulator,
    redis_steps,
    collect_steps,
):
    today = _today()
    emulator.serve_home(
        [pages.carousel_card("bad-date-carousel", "Bad Date Carousel")],
        {"bad-date-carousel": "29-12-2026"},
    )
    _serve_stop_listing(emulator, today)

    result = collect_steps.call_collect_to_redis(
        site_researcher.service,
        "run-t021",
        today,
        days_back=1,
    )

    assert result.error is None
    page = redis_steps.page_by_source("carousel", 0)[0]
    assert page.games == [
        records.carousel_game(
            "bad-date-carousel",
            "Bad Date Carousel",
            None,
            base_url=site_researcher.mc.base_url,
        )
    ]
    assert page.parse_errors[0]["reason"] == "invalid_release_date"
    assert page.parse_errors[0]["slug"] == "bad-date-carousel"
    assert result.summary["total_found"] == 1
    assert result.summary["parse_errors_total"] == 1


@qase.id(181)
def test_t022_absent_carousel_gives_carousel_not_found_and_continues_listing(
    site_researcher,
    emulator,
    redis_steps,
    collect_steps,
):
    today = _today()
    site_researcher.config["research"]["max_pages"] = 1
    emulator.serve_home([], {}, include_carousel=False)
    emulator.serve_listing(1, [pages.listing_card("listing-game", "Listing Game", today)])

    result = collect_steps.call_collect_to_redis(
        site_researcher.service,
        "run-t022",
        today,
        days_back=1,
    )

    assert result.error is None
    assert result.summary == {
        "run_id": "run-t022",
        "pages": 2,
        "total_found": 1,
        "parse_errors_total": 1,
        "last_page": 1,
    }
    carousel = redis_steps.page_by_source("carousel", 0)[0]
    assert carousel.games == []
    assert carousel.parse_errors == [{"scope": "page", "reason": "carousel_not_found"}]
    listing = redis_steps.page_by_source("listing", 1)[0]
    assert [g["slug"] for g in listing.games] == ["listing-game"]


@qase.id(182)
def test_t023_broken_nuxt_json_cards_saved_without_dates(
    site_researcher,
    emulator,
    redis_steps,
    collect_steps,
):
    today = _today()
    emulator.serve_home(
        [pages.carousel_card("broken-nuxt-card", "Broken Nuxt Card")],
        None,
        broken_nuxt=True,
    )
    _serve_stop_listing(emulator, today)

    result = collect_steps.call_collect_to_redis(
        site_researcher.service,
        "run-t023",
        today,
        days_back=1,
    )

    assert result.error is None
    page = redis_steps.page_by_source("carousel", 0)[0]
    assert page.games == [
        records.carousel_game(
            "broken-nuxt-card",
            "Broken Nuxt Card",
            None,
            base_url=site_researcher.mc.base_url,
        )
    ]
    assert page.parse_errors[0]["reason"] == "missing_release_date"
    assert result.summary["total_found"] == 1
    assert result.summary["parse_errors_total"] == 1
    assert result.summary["last_page"] == 1


@qase.id(183)
def test_t024_broken_carousel_cards_are_skipped_valid_kept(
    site_researcher,
    emulator,
    redis_steps,
    collect_steps,
):
    today = _today()
    cards = [
        pages.carousel_card("missing-link", "Missing Link", include_link=False),
        pages.carousel_card("bad-slug", "Bad Slug", href="/game/Bad Slug/"),
        pages.carousel_card("missing-title", "Missing Title", include_title=False),
        pages.carousel_card("empty-title", "Empty Title", title_text=""),
        pages.carousel_card("valid-carousel", "Valid Carousel"),
    ]
    emulator.serve_home(cards, {"valid-carousel": today.isoformat()})
    _serve_stop_listing(emulator, today)

    result = collect_steps.call_collect_to_redis(
        site_researcher.service,
        "run-t024",
        today,
        days_back=1,
    )

    assert result.error is None
    page = redis_steps.page_by_source("carousel", 0)[0]
    assert [g["slug"] for g in page.games] == ["valid-carousel"]
    assert [e["reason"] for e in page.parse_errors] == [
        "missing_link",
        "invalid_slug",
        "missing_title",
        "empty_title",
    ]
    assert [e["index"] for e in page.parse_errors] == [0, 1, 2, 3]
    assert result.summary["total_found"] == 1
    assert result.summary["parse_errors_total"] == 4
    assert result.summary["last_page"] == 1


@qase.id(206)
def test_t047_carousel_optional_fields_null_without_errors(
    site_researcher,
    emulator,
    redis_steps,
    collect_steps,
):
    today = _today()
    emulator.serve_home(
        [
            pages.carousel_card("no-cover", "No Cover", include_cover=False),
            pages.carousel_card("empty-cover", "Empty Cover", cover_src=""),
        ],
        {
            "no-cover": today.isoformat(),
            "empty-cover": today.isoformat(),
        },
    )
    _serve_stop_listing(emulator, today)

    result = collect_steps.call_collect_to_redis(
        site_researcher.service,
        "run-t047",
        today,
        days_back=1,
    )

    assert result.error is None
    page = redis_steps.page_by_source("carousel", 0)[0]
    assert page.parse_errors == []
    assert page.games == [
        records.carousel_game(
            "no-cover",
            "No Cover",
            today,
            base_url=site_researcher.mc.base_url,
            cover_url=None,
        ),
        records.carousel_game(
            "empty-cover",
            "Empty Cover",
            today,
            base_url=site_researcher.mc.base_url,
            cover_url=None,
        ),
    ]
    assert all(g["cover_url"] is None for g in page.games)
    assert all(g["description"] is None for g in page.games)
    assert page.fields["source"] == "carousel"
    assert page.fields["page"] == "0"
    assert expected.is_utc_z(page.collected_at)
    assert result.summary["parse_errors_total"] == 0
