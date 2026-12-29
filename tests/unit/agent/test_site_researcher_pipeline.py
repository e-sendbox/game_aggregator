from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone

import pytest

from src.models import Research
from src.processors.site_researcher import SiteResearcher


class StubRL:
    def __init__(self) -> None:
        self.run_id = "run-stub"
        self.infos: list[str] = []
        self.errors: list[str] = []
        self.events: list[tuple[str, dict]] = []

    def start_run(self, run_id: str | None = None) -> str:
        self.run_id = run_id or "run-stub"
        return self.run_id

    def info(self, message: str) -> None:
        self.infos.append(message)

    def error(self, message: str, **kwargs) -> None:
        self.errors.append(message)

    def emit_event(self, event_type: str, **kwargs) -> None:
        self.events.append((event_type, kwargs))


class StubPipelineService:
    def __init__(self) -> None:
        self.calls: list[tuple] = []
        self.collect_error: Exception | None = None

    def collect_to_redis(self, run_id, today, days_back=1):
        self.calls.append(("collect_to_redis", run_id, days_back))
        if self.collect_error is not None:
            raise self.collect_error
        return {
            "run_id": run_id,
            "pages": 1,
            "total_found": 3,
            "parse_errors_total": 0,
            "last_page": 1,
        }

    def load_games_for_enrichment(self, game_ids):
        self.calls.append(("load_games_for_enrichment", list(game_ids)))
        return [{"db_id": game_id} for game_id in game_ids]

    def enrich_game_cards(self, games, research_id, activity_template=None):
        self.calls.append(("enrich_game_cards", games, research_id))
        return {}

    def collect_comments(self, game_ids, research_id):
        self.calls.append(("collect_comments", list(game_ids), research_id))
        return 0

    def analyze_comments(self, game_ids, research_id):
        self.calls.append(("analyze_comments", list(game_ids), research_id))
        return 0, 0

    def fill_game_params(self, game_ids, research_id, activity_template=None):
        self.calls.append(("fill_game_params", list(game_ids), research_id))

    def finalize_research(self, research_id):
        self.calls.append(("finalize_research", research_id))
        return []


class StubWorker:
    def __init__(self, research_id: int, calls: list[tuple] | None = None) -> None:
        self.research_id = research_id
        self.calls = calls if calls is not None else []
        self.error: Exception | None = None

    def process(self, run_id, *, today=None, started_at=None):
        self.calls.append(("worker_process", run_id))
        if self.error is not None:
            raise self.error
        return {
            "research_id": self.research_id,
            "pages": 1,
            "total_found": 3,
            "unique_found": 3,
            "parse_errors_total": 0,
        }


def _site(db, service, worker) -> SiteResearcher:
    site = SiteResearcher.__new__(SiteResearcher)
    site.config = {"research": {"days_back": 1}}
    site.db = db
    site.service = service
    site.collect_worker = worker
    site.rl = StubRL()
    return site


def _seed_research(
    db,
    new_ids: list[int],
    started_at: datetime | None = None,
) -> int:
    with db.session() as session:
        research = Research(
            started_at=started_at or datetime.now(timezone.utc),
            day_game_ids=json.dumps([1, 2, 3]),
            new_in_db_ids=json.dumps(new_ids),
            new_in_research_ids=json.dumps([1, 2, 3]),
        )
        session.add(research)
        session.commit()
        return research.id


def test_reset_today_researches_deletes_today_and_emits_reset(db):
    now = datetime.now(timezone.utc)
    today_id = _seed_research(db, [1], started_at=now)
    yesterday_id = _seed_research(db, [2], started_at=now - timedelta(days=1))
    site = _site(db, StubPipelineService(), StubWorker(1))

    deleted = site.reset_today_researches(now.date())

    assert deleted == 1
    with db.session() as session:
        assert session.get(Research, today_id) is None
        assert session.get(Research, yesterday_id) is not None
    reset_events = [kwargs for event, kwargs in site.rl.events if event == "run.reset"]
    assert len(reset_events) == 1
    assert reset_events[0]["stage"] == "web"
    assert reset_events[0]["metrics"] == {"deleted_researches": 1}


def test_collect_new_games_stops_after_registration(db):
    research_id = _seed_research(db, [1, 2])
    service = StubPipelineService()
    worker = StubWorker(research_id, service.calls)
    site = _site(db, service, worker)
    started_at = datetime.now(timezone.utc)

    result = site.collect_new_games(
        "run-stub",
        started_at.date(),
        started_at,
        days_back=1,
    )

    assert [call[0] for call in service.calls] == [
        "collect_to_redis",
        "worker_process",
    ]
    assert result["research_id"] == research_id
    assert result["new_in_db_ids"] == [1, 2]
    assert result["summary"]["total_found"] == 3
    assert result["worker_result"]["unique_found"] == 3
    assert [event for event, _ in site.rl.events] == [
        "stage.started",
        "stage.finished",
    ]


def test_update_games_stops_before_comments_and_analysis(db):
    research_id = _seed_research(db, [1])
    service = StubPipelineService()
    site = _site(db, service, StubWorker(research_id, service.calls))

    site.update_games(research_id, [3, 4])

    assert service.calls == [("fill_game_params", [3, 4], research_id)]


def test_comment_bricks_only_call_service_for_given_ids(db):
    service = StubPipelineService()
    site = _site(db, service, StubWorker(1, service.calls))

    site.collect_comments_for([1, 2], 7)
    site.analyze_comments_for([3], 8)

    assert service.calls == [
        ("collect_comments", [1, 2], 7),
        ("analyze_comments", [3], 8),
    ]


def test_research_new_game_calls_worker_and_continues_pipeline(db):
    research_id = _seed_research(db, [1, 2])
    service = StubPipelineService()
    worker = StubWorker(research_id, service.calls)
    site = _site(db, service, worker)

    site.research_new_game("тест")

    assert [call[0] for call in service.calls] == [
        "collect_to_redis",
        "worker_process",
        "load_games_for_enrichment",
        "enrich_game_cards",
        "collect_comments",
        "analyze_comments",
    ]
    assert service.calls[1][1] == "run-stub"
    assert service.calls[2][1] == [1, 2]
    assert service.calls[3][2] == research_id
    assert site.rl.errors == []


def test_research_new_game_collect_error_skips_worker_and_downstream(db):
    service = StubPipelineService()
    service.collect_error = RuntimeError("collect failed at page 1: listing down")
    worker = StubWorker(1, service.calls)
    site = _site(db, service, worker)

    with pytest.raises(RuntimeError, match="listing down"):
        site.research_new_game("тест")

    assert [call[0] for call in service.calls] == ["collect_to_redis"]
    assert any(event == "run.failed" for event, _ in site.rl.events)


def test_research_new_game_worker_error_stops_pipeline(db):
    service = StubPipelineService()
    worker = StubWorker(1, service.calls)
    worker.error = RuntimeError("database busy")
    site = _site(db, service, worker)

    with pytest.raises(RuntimeError, match="database busy"):
        site.research_new_game("тест")

    assert [call[0] for call in service.calls] == [
        "collect_to_redis",
        "worker_process",
    ]
    assert any(event == "run.failed" for event, _ in site.rl.events)


def test_research_upd_game_uses_explicit_research_id_and_finalizes(db):
    research_id = _seed_research(db, [1, 2])
    service = StubPipelineService()
    site = _site(db, service, StubWorker(research_id, service.calls))

    site.research_upd_game("тест", research_id=research_id)

    assert [call[0] for call in service.calls] == [
        "fill_game_params",
        "collect_comments",
        "analyze_comments",
        "finalize_research",
    ]
    assert service.calls[0][1] == [3]
    assert service.calls[1][1] == [3]
    assert service.calls[2][1] == [3]
    with db.session() as session:
        row = session.get(Research, research_id)
        assert row.ended_at is not None
