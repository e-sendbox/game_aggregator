from __future__ import annotations

import json

import pytest
from qase.pytest import qase

from tests.integration.new_game.data import exact_case
from tests.integration.new_game.data.expected import is_utc_z
from tests.integration.new_game.steps.collect_steps import RecordingWorker


pytestmark = [pytest.mark.integration, pytest.mark.new_game]


@qase.id(220)
def test_t061_positive_emulator_exact_pages_summary_and_registration(
    site_researcher,
    emulator,
    redis_steps,
    db_steps,
):
    site_researcher.config["research"]["max_pages"] = 10
    exact_case.serve(emulator)
    base_url = site_researcher.mc.base_url

    snapshot: dict[str, object] = {}

    def capture_pages(run_id: str, _kwargs: dict) -> None:
        snapshot["pages"] = redis_steps.page_records_for_run(run_id)

    worker = RecordingWorker(
        site_researcher.collect_worker,
        before_process=capture_pages,
    )
    site_researcher.collect_worker = worker

    collected = site_researcher.collect_new_games(
        exact_case.RUN_ID,
        exact_case.TODAY,
        exact_case.STARTED_AT,
        days_back=exact_case.DAYS_BACK,
    )

    assert emulator.requests() == exact_case.EXPECTED_REQUEST_PATHS

    pages = snapshot["pages"]
    assert isinstance(pages, list)
    assert [(page.source, page.page) for page in pages] == exact_case.EXPECTED_PAGE_ORDER
    for page in pages:
        assert set(page.fields) == exact_case.EXPECTED_PAGE_FIELDS
        assert page.kind == "page"
        assert page.run_id == exact_case.RUN_ID
        assert page.parse_errors == []
        assert json.loads(page.fields["parse_errors"]) == []
        assert is_utc_z(page.collected_at)

    expected_games = [
        exact_case.expected_carousel_games(base_url),
        exact_case.expected_listing_page_one_games(base_url),
        [],
    ]
    assert [page.games for page in pages] == expected_games
    assert [json.loads(page.fields["games"]) for page in pages] == expected_games

    assert collected["summary"] == exact_case.expected_summary()
    assert collected["worker_result"] == exact_case.expected_worker_result()
    assert collected["research_id"] == 1
    assert collected["new_in_db_ids"] == [1, 2, 3]

    assert len(worker.calls) == 1
    assert worker.calls[0]["run_id"] == exact_case.RUN_ID
    assert worker.calls[0]["today"] == exact_case.TODAY
    assert worker.calls[0]["started_at"] == exact_case.STARTED_AT
    assert worker.results == [exact_case.expected_worker_result()]

    research = db_steps.research_json(1)
    assert research == {
        "id": 1,
        "started_at": research["started_at"],
        "ended_at": None,
        "people_processed": False,
        "day_game_ids": [1, 2, 3],
        "new_in_db_ids": [1, 2, 3],
        "new_in_research_ids": [1, 2, 3],
        "unsuccess_ids": [],
    }
    assert str(research["started_at"]) == "2026-12-29 12:00:00"

    runs = db_steps.reader.collect_runs()
    assert len(runs) == 1
    assert runs[0].run_id == exact_case.RUN_ID
    assert runs[0].research_id == 1

    games = db_steps.reader.games()
    assert [game.slug for game in games] == [
        "carousel-alpha",
        "listing-today",
        "listing-yesterday",
    ]
    assert [
        (game.title, game.url, game.cover_url, game.description)
        for game in games
    ] == [
        (
            "Carousel Alpha",
            f"{base_url}/game/carousel-alpha/",
            "https://img.test/carousel-alpha.jpg",
            None,
        ),
        (
            "Listing Today",
            f"{base_url}/game/listing-today/",
            "https://img.test/listing-today.jpg",
            "Today description",
        ),
        (
            "Listing Yesterday",
            f"{base_url}/game/listing-yesterday/",
            "https://img.test/listing-yesterday.jpg",
            "Yesterday description",
        ),
    ]
    assert db_steps.counts() == {
        "researches": 1,
        "games": 3,
        "collect_runs": 1,
        "collect_errors": 0,
        "comments": 0,
        "analyses": 0,
    }

    assert redis_steps.page_records() == []
    assert redis_steps.forbidden_keys() == []
    assert redis_steps.markers() == []
    assert redis_steps.run_lock_exists() is False
    assert all(key == "research:collect" for key in redis_steps.keys())
