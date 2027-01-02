from __future__ import annotations

from datetime import date, datetime, timezone
from typing import Any

from tests.integration.new_game.data import pages, records

RUN_ID = "run-t061"
TODAY = date(2026, 12, 29)
DAYS_BACK = 2
STARTED_AT = datetime(2026, 12, 29, 12, 0, tzinfo=timezone.utc)

CAROUSEL_GAME = {
    "slug": "carousel-alpha",
    "title": "Carousel Alpha",
    "release_date": date(2026, 12, 29),
    "cover_url": "https://img.test/carousel-alpha.jpg",
}

LISTING_TODAY = {
    "slug": "listing-today",
    "title": "Listing Today",
    "release_date": date(2026, 12, 29),
    "cover_url": "https://img.test/listing-today.jpg",
    "description": "Today description",
}

LISTING_YESTERDAY = {
    "slug": "listing-yesterday",
    "title": "Listing Yesterday",
    "release_date": date(2026, 12, 28),
    "cover_url": "https://img.test/listing-yesterday.jpg",
    "description": "Yesterday description",
}

LISTING_OLD = {
    "slug": "listing-old",
    "title": "Listing Old",
    "release_date": date(2026, 12, 27),
    "cover_url": "https://img.test/listing-old.jpg",
    "description": "Old description",
}

LISTING_STOP = {
    "slug": "listing-stop",
    "title": "Listing Stop",
    "release_date": date(2026, 12, 20),
    "cover_url": "https://img.test/listing-stop.jpg",
    "description": "Stop description",
}

EXPECTED_PAGE_ORDER = [
    ("carousel", 0),
    ("listing", 1),
    ("listing", 2),
]
EXPECTED_REQUEST_PATHS = [
    "/game/",
    "/browse/game/all/all/all-time/new/",
    "/browse/game/all/all/all-time/new/?page=2",
]
EXPECTED_PAGE_FIELDS = {
    "kind",
    "run_id",
    "source",
    "page",
    "games",
    "parse_errors",
    "collected_at",
}


def serve(emulator: Any) -> None:
    carousel = pages.carousel_card(
        CAROUSEL_GAME["slug"],
        CAROUSEL_GAME["title"],
        cover_url=CAROUSEL_GAME["cover_url"],
    )
    emulator.serve_home(
        [carousel],
        {CAROUSEL_GAME["slug"]: CAROUSEL_GAME["release_date"].isoformat()},
    )
    emulator.serve_listing(
        1,
        [
            pages.listing_card(
                LISTING_TODAY["slug"],
                LISTING_TODAY["title"],
                LISTING_TODAY["release_date"],
                cover_url=LISTING_TODAY["cover_url"],
                description=LISTING_TODAY["description"],
            ),
            pages.listing_card(
                LISTING_YESTERDAY["slug"],
                LISTING_YESTERDAY["title"],
                LISTING_YESTERDAY["release_date"],
                cover_url=LISTING_YESTERDAY["cover_url"],
                description=LISTING_YESTERDAY["description"],
            ),
            pages.listing_card(
                LISTING_OLD["slug"],
                LISTING_OLD["title"],
                LISTING_OLD["release_date"],
                cover_url=LISTING_OLD["cover_url"],
                description=LISTING_OLD["description"],
            ),
        ],
    )
    emulator.serve_listing(
        2,
        [
            pages.listing_card(
                LISTING_STOP["slug"],
                LISTING_STOP["title"],
                LISTING_STOP["release_date"],
                cover_url=LISTING_STOP["cover_url"],
                description=LISTING_STOP["description"],
            )
        ],
    )


def expected_carousel_games(base_url: str) -> list[dict[str, Any]]:
    return [
        records.carousel_game(
            CAROUSEL_GAME["slug"],
            CAROUSEL_GAME["title"],
            CAROUSEL_GAME["release_date"],
            base_url=base_url,
            cover_url=CAROUSEL_GAME["cover_url"],
        )
    ]


def expected_listing_page_one_games(base_url: str) -> list[dict[str, Any]]:
    return [
        records.listing_game(
            LISTING_TODAY["slug"],
            LISTING_TODAY["title"],
            LISTING_TODAY["release_date"],
            base_url=base_url,
            cover_url=LISTING_TODAY["cover_url"],
            description=LISTING_TODAY["description"],
        ),
        records.listing_game(
            LISTING_YESTERDAY["slug"],
            LISTING_YESTERDAY["title"],
            LISTING_YESTERDAY["release_date"],
            base_url=base_url,
            cover_url=LISTING_YESTERDAY["cover_url"],
            description=LISTING_YESTERDAY["description"],
        ),
    ]


def expected_summary() -> dict[str, Any]:
    return {
        "run_id": RUN_ID,
        "pages": 3,
        "total_found": 3,
        "parse_errors_total": 0,
        "last_page": 2,
    }


def expected_worker_result() -> dict[str, Any]:
    return {
        "research_id": 1,
        "pages": 3,
        "total_found": 3,
        "unique_found": 3,
        "parse_errors_total": 0,
    }
