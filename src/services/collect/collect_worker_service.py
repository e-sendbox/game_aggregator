from __future__ import annotations

import json
from datetime import date, datetime
from typing import Any

from src.clients.redis import RedisStreamClient

from .collect_registration_service import CollectRegistrationService


class CollectWorkerService:
    """Синхронно обрабатывает накопленные page-записи и регистрирует Research."""

    def __init__(
        self,
        redis_client: RedisStreamClient,
        registration_service: CollectRegistrationService,
    ) -> None:
        self.redis = redis_client
        self.registration_service = registration_service

    @staticmethod
    def _to_int(value: Any) -> int | None:
        if value is None or isinstance(value, bool):
            return None
        try:
            return int(value)
        except (TypeError, ValueError):
            return None

    @staticmethod
    def _decode_games(
        raw_games: Any,
        *,
        errors: list[dict[str, Any]],
    ) -> list[dict[str, Any]]:
        if not raw_games:
            return []
        try:
            decoded = json.loads(raw_games)
        except Exception as exc:
            errors.append(
                {
                    "scope": "page",
                    "reason": "invalid_games_json",
                    "error": str(exc),
                }
            )
            return []
        if not isinstance(decoded, list):
            errors.append(
                {
                    "scope": "page",
                    "reason": "invalid_games_payload",
                    "error": "games is not a list",
                }
            )
            return []
        games: list[dict[str, Any]] = []
        for index, item in enumerate(decoded):
            if isinstance(item, dict):
                games.append(item)
            else:
                errors.append(
                    {
                        "scope": "card",
                        "reason": "invalid_game_payload",
                        "index": index,
                        "error": str(item),
                    }
                )
        return games

    @staticmethod
    def _decode_parse_errors(
        raw_parse_errors: Any,
        *,
        errors: list[dict[str, Any]],
    ) -> list[dict[str, Any]]:
        if not raw_parse_errors:
            return []
        try:
            decoded = json.loads(raw_parse_errors)
        except Exception as exc:
            errors.append(
                {
                    "scope": "page",
                    "reason": "invalid_parse_errors_json",
                    "error": str(exc),
                }
            )
            return []
        if not isinstance(decoded, list):
            errors.append(
                {
                    "scope": "page",
                    "reason": "invalid_parse_errors_payload",
                    "error": "parse_errors is not a list",
                }
            )
            return []
        result: list[dict[str, Any]] = []
        for item in decoded:
            if isinstance(item, dict):
                result.append(dict(item))
            else:
                result.append(
                    {
                        "scope": "page",
                        "reason": "invalid_parse_error",
                        "error": str(item),
                    }
                )
        return result

    def process(
        self,
        run_id: str,
        *,
        today: date | None = None,
        started_at: datetime | None = None,
    ) -> dict[str, Any]:
        entries = self.redis.read_pages()
        all_games: list[dict[str, Any]] = []
        parse_errors: list[dict[str, Any]] = []
        entry_ids: list[str] = []

        for entry_id, fields in entries:
            entry_fields = dict(fields or {})
            source = entry_fields.get("source")
            page_raw = entry_fields.get("page")
            page_value = self._to_int(page_raw)

            page_errors: list[dict[str, Any]] = []
            games = self._decode_games(entry_fields.get("games"), errors=page_errors)
            page_errors.extend(
                self._decode_parse_errors(
                    entry_fields.get("parse_errors"),
                    errors=page_errors,
                )
            )
            for item in page_errors:
                if item.get("source") is None:
                    item["source"] = source
                if item.get("page") is None:
                    item["page"] = page_value if page_value is not None else page_raw

            all_games.extend(games)
            parse_errors.extend(page_errors)
            entry_ids.append(entry_id)

        research_id = self.registration_service.save_completed_run(
            run_id,
            all_games,
            today=today,
            started_at=started_at,
            parse_errors=parse_errors,
        )
        self.redis.delete_entries(*entry_ids)
        unique_slugs = {
            str(game.get("slug") or "").strip()
            for game in all_games
            if str(game.get("slug") or "").strip()
        }
        return {
            "research_id": int(research_id),
            "pages": len(entry_ids),
            "total_found": len(all_games),
            "unique_found": len(unique_slugs),
            "parse_errors_total": len(parse_errors),
        }
