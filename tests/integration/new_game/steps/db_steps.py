from __future__ import annotations

import json
from typing import Any

from tests.integration.new_game.clients.db_reader import DbReader


class DbSteps:
    def __init__(self, reader: DbReader) -> None:
        self.reader = reader

    def research_json(self, research_id: int) -> dict[str, Any] | None:
        row = self.reader.research(research_id)
        if row is None:
            return None
        return {
            "id": row.id,
            "started_at": row.started_at,
            "ended_at": row.ended_at,
            "people_processed": row.people_processed,
            "day_game_ids": json.loads(row.day_game_ids or "[]"),
            "new_in_db_ids": json.loads(row.new_in_db_ids or "[]"),
            "new_in_research_ids": json.loads(row.new_in_research_ids or "[]"),
            "unsuccess_ids": json.loads(row.unsuccess_ids or "[]"),
        }

    def latest_research_json(self) -> dict[str, Any] | None:
        rows = self.reader.researches()
        if not rows:
            return None
        return self.research_json(rows[-1].id)

    def game_slugs(self) -> list[str]:
        return [g.slug for g in self.reader.games()]

    def games_by_slug(self) -> dict[str, Any]:
        return {g.slug: g for g in self.reader.games()}

    def collect_run_research_id(self, run_id: str) -> int | None:
        row = self.reader.collect_run(run_id)
        return int(row.research_id) if row is not None else None

    def collect_error_reasons(self) -> list[str]:
        return [str(e.reason) for e in self.reader.collect_errors()]

    def counts(self) -> dict[str, int]:
        return self.reader.counts()
