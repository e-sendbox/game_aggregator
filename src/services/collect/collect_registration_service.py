from __future__ import annotations

import json
from datetime import date, datetime, timezone
from typing import Any, Mapping, Sequence

from sqlalchemy.dialects.sqlite import insert as sqlite_insert

from src.db import Database
from src.models import CollectError, CollectRun, Game, Research


class CollectRegistrationService:
    """Регистрирует собранный пул: дедуп, UPSERT игр и создание Research."""

    def __init__(self, db: Database) -> None:
        self.db = db

    @staticmethod
    def _parse_datetime(value: Any) -> datetime | None:
        if isinstance(value, datetime):
            return value
        if not isinstance(value, str) or not value.strip():
            return None
        try:
            parsed = datetime.fromisoformat(
                value.strip().replace("Z", "+00:00")
            )
        except ValueError:
            return None
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        return parsed

    @staticmethod
    def _parse_today(value: Any, started_at: datetime) -> date:
        if isinstance(value, date) and not isinstance(value, datetime):
            return value
        if isinstance(value, str) and value.strip():
            try:
                return date.fromisoformat(value.strip())
            except ValueError:
                pass
        return started_at.date()

    @staticmethod
    def _dedup_games(games: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
        seen: set[str] = set()
        unique: list[dict[str, Any]] = []
        for game in games:
            if not isinstance(game, Mapping):
                continue
            slug = str(game.get("slug") or "").strip()
            title = str(game.get("title") or "").strip()
            if not slug or not title or slug in seen:
                continue
            seen.add(slug)
            cover_url = game.get("cover_url")
            description = game.get("description")
            unique.append(
                {
                    "slug": slug,
                    "title": title,
                    "url": str(game.get("url") or ""),
                    "cover_url": (
                        str(cover_url) if cover_url is not None else None
                    ),
                    "description": (
                        str(description) if description is not None else None
                    ),
                }
            )
        return unique

    @staticmethod
    def _to_int(value: Any) -> int | None:
        if value is None or isinstance(value, bool):
            return None
        try:
            return int(value)
        except (TypeError, ValueError):
            return None

    @staticmethod
    def _to_str(value: Any) -> str | None:
        if value is None:
            return None
        return str(value)

    @classmethod
    def _build_collect_errors(
        cls,
        run_id: str,
        research_id: int | None,
        parse_errors: Sequence[Mapping[str, Any]] | None,
        created_at: datetime,
    ) -> list[CollectError]:
        rows: list[CollectError] = []
        for item in parse_errors or []:
            if not isinstance(item, Mapping):
                rows.append(
                    CollectError(
                        run_id=run_id,
                        research_id=research_id,
                        scope="page",
                        reason="invalid_parse_error",
                        error=str(item),
                        created_at=created_at,
                    )
                )
                continue
            rows.append(
                CollectError(
                    run_id=run_id,
                    research_id=research_id,
                    source=cls._to_str(item.get("source")),
                    page=cls._to_int(item.get("page")),
                    scope=cls._to_str(item.get("scope")),
                    reason=cls._to_str(item.get("reason")),
                    card_index=cls._to_int(item.get("index")),
                    href=cls._to_str(item.get("href")),
                    slug=cls._to_str(item.get("slug")),
                    error=cls._to_str(item.get("error")),
                    created_at=created_at,
                )
            )
        return rows

    def save_completed_run(
        self,
        run_id: str,
        games: Sequence[Mapping[str, Any]],
        *,
        today: date | datetime | str | None = None,
        started_at: datetime | str | None = None,
        parse_errors: Sequence[Mapping[str, Any]] | None = None,
    ) -> int:
        with self.db.session() as session:
            existing_run = session.get(CollectRun, run_id)
            if existing_run is not None:
                return int(existing_run.research_id)

            unique_games = self._dedup_games(games)
            parsed_started_at = self._parse_datetime(started_at)
            if parsed_started_at is None:
                parsed_started_at = datetime.now(timezone.utc)
            resolved_today = self._parse_today(today, parsed_started_at)
            now = datetime.now(timezone.utc)

            inserted_by_slug: dict[str, int] = {}
            if unique_games:
                rows = [
                    {
                        "slug": game["slug"],
                        "title": game["title"],
                        "url": game["url"],
                        "first_seen_at": now,
                        "cover_url": game["cover_url"],
                        "description": game["description"],
                    }
                    for game in unique_games
                ]
                stmt = (
                    sqlite_insert(Game)
                    .values(rows)
                    .on_conflict_do_nothing(index_elements=["slug"])
                    .returning(Game.id, Game.slug)
                )
                inserted_rows = session.execute(stmt).all()
                inserted_by_slug = {
                    str(slug): int(game_id)
                    for game_id, slug in inserted_rows
                }

            slugs = [game["slug"] for game in unique_games]
            ids_by_slug: dict[str, int] = dict(inserted_by_slug)
            remaining = [slug for slug in slugs if slug not in ids_by_slug]
            if remaining:
                ids_by_slug.update(
                    self.db.get_game_ids_by_slugs(session, remaining)
                )
            missing = [slug for slug in slugs if slug not in ids_by_slug]
            if missing:
                raise RuntimeError(
                    f"failed to resolve game ids for slugs: {missing}"
                )

            day_ids = [ids_by_slug[slug] for slug in slugs]
            inserted_slugs = set(inserted_by_slug)
            new_in_db_ids = [
                ids_by_slug[slug]
                for slug in slugs
                if slug in inserted_slugs
            ]
            prev_ids = self.db.get_last_research_ids(session, resolved_today)
            new_in_research_ids = (
                day_ids
                if prev_ids is None
                else [game_id for game_id in day_ids if game_id not in prev_ids]
            )

            research = Research(
                started_at=parsed_started_at,
                day_game_ids=json.dumps(day_ids),
                new_in_db_ids=json.dumps(new_in_db_ids),
                new_in_research_ids=json.dumps(new_in_research_ids),
            )
            session.add(research)
            session.flush()
            research_id = int(research.id)
            session.add(
                CollectRun(
                    run_id=run_id,
                    research_id=research_id,
                    created_at=now,
                )
            )
            error_rows = self._build_collect_errors(
                run_id,
                research_id,
                parse_errors,
                now,
            )
            if error_rows:
                session.add_all(error_rows)
            session.commit()
            return research_id
