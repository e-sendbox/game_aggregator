from __future__ import annotations

import json
from datetime import datetime, timezone

from src.models import CollectError, CollectRun, Game, Research
from src.services.collect.collect_registration_service import (
    CollectRegistrationService,
)


def _add_game(
    db,
    slug: str,
    *,
    title: str = "Existing",
    developer: str | None = None,
    description: str | None = None,
) -> int:
    with db.session() as session:
        game = Game(
            slug=slug,
            title=title,
            url=f"https://www.metacritic.com/game/{slug}/",
            first_seen_at=datetime.now(timezone.utc),
            developer=developer,
            description=description,
        )
        session.add(game)
        session.commit()
        return game.id


def test_save_completed_run_dedups_upserts_and_registers_research(db):
    existing_id = _add_game(
        db,
        "existing",
        title="Existing",
        developer="Dev",
        description="Rich description",
    )
    service = CollectRegistrationService(db)

    research_id = service.save_completed_run(
        "run-1",
        [
            {
                "slug": "new-game",
                "title": "New Game",
                "url": "https://www.metacritic.com/game/new-game/",
                "cover_url": "cover.jpg",
                "description": "listing description",
            },
            {
                "slug": "existing",
                "title": "Existing from listing",
                "url": "https://www.metacritic.com/game/existing/",
                "cover_url": None,
                "description": "listing description",
            },
            {
                "slug": "new-game",
                "title": "Duplicate",
                "url": "https://www.metacritic.com/game/new-game/",
            },
        ],
        today="2026-08-15",
        started_at="2026-08-15T10:00:00.000Z",
    )

    with db.session() as session:
        research = session.get(Research, research_id)
        assert research is not None
        new_game = session.query(Game).filter_by(slug="new-game").one()
        existing = session.get(Game, existing_id)
        day_ids = json.loads(research.day_game_ids)
        assert day_ids == [new_game.id, existing_id]
        assert json.loads(research.new_in_db_ids) == [new_game.id]
        assert json.loads(research.new_in_research_ids) == [
            new_game.id,
            existing_id,
        ]
        assert research.started_at.date().isoformat() == "2026-08-15"
        assert research.people_processed is False
        assert research.ended_at is None
        assert research.unsuccess_ids == "[]"

        assert new_game.title == "New Game"
        assert new_game.cover_url == "cover.jpg"
        assert new_game.description == "listing description"
        assert new_game.developer is None
        assert new_game.first_seen_at is not None

        assert existing.title == "Existing"
        assert existing.developer == "Dev"
        assert existing.description == "Rich description"

        collect_run = session.get(CollectRun, "run-1")
        assert collect_run is not None
        assert collect_run.research_id == research_id

    replay_id = service.save_completed_run(
        "run-1",
        [{"slug": "other", "title": "Other", "url": "https://example.test/"}],
        today="2026-08-15",
    )
    assert replay_id == research_id
    with db.session() as session:
        assert session.query(Research).count() == 1
        assert session.query(Game).count() == 2
        assert session.query(CollectRun).count() == 1


def test_save_completed_run_computes_delta_against_previous_research(db):
    seen_id = _add_game(db, "seen")
    with db.session() as session:
        session.add(
            Research(
                started_at=datetime(2026, 8, 15, 8, 0, tzinfo=timezone.utc),
                day_game_ids=json.dumps([seen_id]),
                new_in_db_ids="[]",
                new_in_research_ids=json.dumps([seen_id]),
            )
        )
        session.commit()

    service = CollectRegistrationService(db)
    research_id = service.save_completed_run(
        "run-2",
        [
            {
                "slug": "seen",
                "title": "Seen",
                "url": "https://www.metacritic.com/game/seen/",
            },
            {
                "slug": "fresh",
                "title": "Fresh",
                "url": "https://www.metacritic.com/game/fresh/",
            },
        ],
        today="2026-08-15",
        started_at="2026-08-15T10:00:00.000Z",
    )

    with db.session() as session:
        research = session.get(Research, research_id)
        fresh = session.query(Game).filter_by(slug="fresh").one()
        assert json.loads(research.day_game_ids) == [seen_id, fresh.id]
        assert json.loads(research.new_in_db_ids) == [fresh.id]
        assert json.loads(research.new_in_research_ids) == [fresh.id]


def test_save_completed_run_empty_pool(db):
    service = CollectRegistrationService(db)
    research_id = service.save_completed_run(
        "run-empty",
        [],
        today="2026-08-15",
        started_at="2026-08-15T10:00:00.000Z",
    )
    with db.session() as session:
        research = session.get(Research, research_id)
        assert json.loads(research.day_game_ids) == []
        assert json.loads(research.new_in_db_ids) == []
        assert json.loads(research.new_in_research_ids) == []
        assert session.get(CollectRun, "run-empty").research_id == research_id


def test_save_completed_run_persists_parse_errors(db):
    service = CollectRegistrationService(db)
    research_id = service.save_completed_run(
        "run-errors",
        [
            {
                "slug": "game",
                "title": "Game",
                "url": "https://www.metacritic.com/game/game/",
            }
        ],
        today="2026-08-15",
        started_at="2026-08-15T10:00:00.000Z",
        parse_errors=[
            {
                "source": "listing",
                "page": "2",
                "scope": "card",
                "reason": "missing_title",
                "index": 1,
                "href": "/game/no-title/",
                "slug": None,
                "error": None,
            }
        ],
    )
    with db.session() as session:
        errors = session.query(CollectError).all()
        assert len(errors) == 1
        error = errors[0]
        assert error.run_id == "run-errors"
        assert error.research_id == research_id
        assert error.source == "listing"
        assert error.page == 2
        assert error.scope == "card"
        assert error.reason == "missing_title"
        assert error.card_index == 1
        assert error.href == "/game/no-title/"
        assert error.created_at is not None
