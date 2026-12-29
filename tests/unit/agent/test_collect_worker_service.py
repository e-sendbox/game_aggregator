from __future__ import annotations

import json
from datetime import date, datetime, timezone

import pytest

from src.clients.redis import RedisConfig, RedisStreamClient
from src.models import CollectError, CollectRun, Game, Research
from src.services.collect.collect_registration_service import (
    CollectRegistrationService,
)
from src.services.collect.collect_worker_service import CollectWorkerService


def _worker(db, fake_redis_client) -> tuple[CollectWorkerService, RedisStreamClient]:
    redis_client = RedisStreamClient(
        RedisConfig(stream="research:collect"),
        client=fake_redis_client,
    )
    registration = CollectRegistrationService(db)
    return CollectWorkerService(redis_client, registration), redis_client


def test_worker_processes_all_accumulated_pages_dedups_and_deletes(
    db,
    fake_redis_client,
):
    worker, redis_client = _worker(db, fake_redis_client)
    redis_client.publish_page(
        "run-old",
        "listing",
        1,
        [
            {
                "slug": "old-only",
                "title": "Old Only",
                "url": "https://www.metacritic.com/game/old-only/",
            },
            {
                "slug": "shared",
                "title": "Shared Old",
                "url": "https://www.metacritic.com/game/shared/",
            },
        ],
        collected_at="2026-08-15T09:00:00.000Z",
    )
    redis_client.publish_page(
        "run-new",
        "carousel",
        0,
        [
            {
                "slug": "shared",
                "title": "Shared New",
                "url": "https://www.metacritic.com/game/shared/",
            },
            {
                "slug": "new-only",
                "title": "New Only",
                "url": "https://www.metacritic.com/game/new-only/",
            },
        ],
        collected_at="2026-08-15T10:00:00.000Z",
    )

    result = worker.process(
        "run-new",
        today=date(2026, 8, 15),
        started_at=datetime(2026, 8, 15, 10, 0, tzinfo=timezone.utc),
    )

    assert result["pages"] == 2
    assert result["total_found"] == 4
    assert result["unique_found"] == 3
    assert result["parse_errors_total"] == 0
    assert fake_redis_client.streams["research:collect"] == []

    with db.session() as session:
        research = session.get(Research, result["research_id"])
        assert research is not None
        assert research.started_at.date() == date(2026, 8, 15)
        assert json.loads(research.day_game_ids) == sorted(
            game.id for game in session.query(Game).all()
        )
        assert session.query(Game).count() == 3
        assert session.query(Game).filter_by(slug="shared").count() == 1
        assert session.get(CollectRun, "run-new").research_id == result["research_id"]


def test_worker_registration_error_keeps_pages_in_redis(db, fake_redis_client):
    worker, redis_client = _worker(db, fake_redis_client)
    redis_client.publish_page(
        "run-new",
        "listing",
        1,
        [
            {
                "slug": "game",
                "title": "Game",
                "url": "https://www.metacritic.com/game/game/",
            }
        ],
    )

    def broken_save(*args, **kwargs):
        raise RuntimeError("database busy")

    worker.registration_service.save_completed_run = broken_save

    with pytest.raises(RuntimeError, match="database busy"):
        worker.process(
            "run-new",
            today=date(2026, 8, 15),
            started_at=datetime(2026, 8, 15, 10, 0, tzinfo=timezone.utc),
        )

    assert len(fake_redis_client.streams["research:collect"]) == 1
    with db.session() as session:
        assert session.query(Research).count() == 0


def test_worker_persists_page_parse_errors(db, fake_redis_client):
    worker, redis_client = _worker(db, fake_redis_client)
    redis_client.publish_page(
        "run-errors",
        "listing",
        2,
        [
            {
                "slug": "good-game",
                "title": "Good Game",
                "url": "https://www.metacritic.com/game/good-game/",
            }
        ],
        parse_errors=[
            {
                "scope": "card",
                "reason": "missing_title",
                "index": 1,
                "href": "/game/no-title/",
            }
        ],
    )

    result = worker.process(
        "run-errors",
        today=date(2026, 8, 15),
        started_at=datetime(2026, 8, 15, 10, 0, tzinfo=timezone.utc),
    )

    assert result["parse_errors_total"] == 1
    with db.session() as session:
        error = session.query(CollectError).one()
        assert error.run_id == "run-errors"
        assert error.research_id == result["research_id"]
        assert error.source == "listing"
        assert error.page == 2
        assert error.reason == "missing_title"
        assert error.card_index == 1
