from __future__ import annotations

from typing import Any

from sqlalchemy import func

from src.db import Database
from src.models import (
    Analysis,
    CollectError,
    CollectRun,
    Comment,
    Game,
    GameParam,
    Platform,
    PlatformRelation,
    Research,
)


class DbReader:
    """Чтение SQLite через отдельные сессии для проверок результатов."""

    def __init__(self, db: Database) -> None:
        self.db = db

    def _detach(self, rows: list[Any]) -> list[Any]:
        return rows

    def researches(self) -> list[Research]:
        with self.db.session() as session:
            rows = session.query(Research).order_by(Research.id.asc()).all()
            session.expunge_all()
            return list(rows)

    def research(self, research_id: int) -> Research | None:
        with self.db.session() as session:
            row = session.get(Research, research_id)
            if row is not None:
                session.expunge(row)
            return row

    def games(self) -> list[Game]:
        with self.db.session() as session:
            rows = session.query(Game).order_by(Game.id.asc()).all()
            session.expunge_all()
            return list(rows)

    def game(self, game_id: int) -> Game | None:
        with self.db.session() as session:
            row = session.get(Game, game_id)
            if row is not None:
                session.expunge(row)
            return row

    def game_by_slug(self, slug: str) -> Game | None:
        with self.db.session() as session:
            row = session.query(Game).filter_by(slug=slug).one_or_none()
            if row is not None:
                session.expunge(row)
            return row

    def collect_runs(self) -> list[CollectRun]:
        with self.db.session() as session:
            rows = session.query(CollectRun).all()
            session.expunge_all()
            return list(rows)

    def collect_run(self, run_id: str) -> CollectRun | None:
        with self.db.session() as session:
            row = session.get(CollectRun, run_id)
            if row is not None:
                session.expunge(row)
            return row

    def collect_errors(self) -> list[CollectError]:
        with self.db.session() as session:
            rows = session.query(CollectError).order_by(CollectError.id.asc()).all()
            session.expunge_all()
            return list(rows)

    def comments(self) -> list[Comment]:
        with self.db.session() as session:
            rows = session.query(Comment).order_by(Comment.id.asc()).all()
            session.expunge_all()
            return list(rows)

    def analyses(self) -> list[Analysis]:
        with self.db.session() as session:
            rows = session.query(Analysis).order_by(Analysis.id.asc()).all()
            session.expunge_all()
            return list(rows)

    def game_params(self) -> list[GameParam]:
        with self.db.session() as session:
            rows = session.query(GameParam).order_by(GameParam.id.asc()).all()
            session.expunge_all()
            return list(rows)

    def platforms(self) -> list[Platform]:
        with self.db.session() as session:
            rows = session.query(Platform).order_by(Platform.id.asc()).all()
            session.expunge_all()
            return list(rows)

    def platform_relations(self) -> list[PlatformRelation]:
        with self.db.session() as session:
            rows = session.query(PlatformRelation).order_by(PlatformRelation.id.asc()).all()
            session.expunge_all()
            return list(rows)

    def counts(self) -> dict[str, int]:
        with self.db.session() as session:
            return {
                "researches": int(session.query(func.count(Research.id)).scalar() or 0),
                "games": int(session.query(func.count(Game.id)).scalar() or 0),
                "collect_runs": int(session.query(func.count(CollectRun.run_id)).scalar() or 0),
                "collect_errors": int(session.query(func.count(CollectError.id)).scalar() or 0),
                "comments": int(session.query(func.count(Comment.id)).scalar() or 0),
                "analyses": int(session.query(func.count(Analysis.id)).scalar() or 0),
            }

    def seed_research(
        self,
        *,
        started_at=None,
        day_game_ids: list[int] | None = None,
        new_in_db_ids: list[int] | None = None,
        new_in_research_ids: list[int] | None = None,
    ) -> int:
        import json
        from datetime import datetime, timezone

        with self.db.session() as session:
            row = Research(
                started_at=started_at or datetime.now(timezone.utc),
                day_game_ids=json.dumps(day_game_ids or []),
                new_in_db_ids=json.dumps(new_in_db_ids or []),
                new_in_research_ids=json.dumps(new_in_research_ids or []),
            )
            session.add(row)
            session.commit()
            return int(row.id)
