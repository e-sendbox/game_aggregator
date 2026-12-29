from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

import redis


def _utc_now() -> str:
    return (
        datetime.now(timezone.utc)
        .isoformat(timespec="milliseconds")
        .replace("+00:00", "Z")
    )


@dataclass(frozen=True)
class RedisConfig:
    url: str = "redis://localhost:6379/0"
    stream: str = "research:collect"
    socket_timeout_seconds: float = 5.0
    page_write_attempts: int = 3
    run_initial_ttl_seconds: float = 60.0

    @classmethod
    def from_app_config(cls, config: dict[str, Any] | None) -> "RedisConfig":
        raw = (config or {}).get("redis") or {}
        return cls(
            url=str(raw.get("url", "redis://localhost:6379/0")),
            stream=str(raw.get("stream", "research:collect")),
            socket_timeout_seconds=float(
                raw.get("socket_timeout_seconds", 5.0)
            ),
            page_write_attempts=int(raw.get("page_write_attempts", 3)),
            run_initial_ttl_seconds=float(
                raw.get("run_initial_ttl_seconds", 60.0)
            ),
        )


class RedisStreamClient:
    """Публикация и чтение собранных страниц в Redis Streams."""

    def __init__(self, config: RedisConfig, client: Any | None = None) -> None:
        self.config = config
        self._client = (
            client
            if client is not None
            else redis.Redis.from_url(
                config.url,
                decode_responses=True,
                socket_timeout=config.socket_timeout_seconds,
                socket_connect_timeout=config.socket_timeout_seconds,
            )
        )

    def ping(self) -> bool:
        return bool(self._client.ping())

    def _xadd(self, fields: dict[str, str]) -> str:
        return str(self._client.xadd(self.config.stream, fields))

    def _find_page_entry(
        self,
        run_id: str,
        source: str,
        page: int,
    ) -> str | None:
        expected_run_id = str(run_id)
        expected_source = str(source)
        expected_page = str(page)
        response = self._client.xrange(
            self.config.stream,
            min="-",
            max="+",
        )
        for entry_id, fields in response or []:
            if not fields:
                continue
            if (
                str(fields.get("kind") or "") == "page"
                and str(fields.get("run_id") or "") == expected_run_id
                and str(fields.get("source") or "") == expected_source
                and str(fields.get("page") or "") == expected_page
            ):
                return str(entry_id)
        return None

    def publish_page(
        self,
        run_id: str,
        source: str,
        page: int,
        games: list[dict[str, Any]],
        *,
        collected_at: str | None = None,
        error: str | None = None,
        parse_errors: list[dict[str, Any]] | None = None,
    ) -> str:
        fields = {
            "kind": "page",
            "run_id": str(run_id),
            "source": str(source),
            "page": str(page),
            "games": json.dumps(games, ensure_ascii=False),
            "parse_errors": json.dumps(parse_errors or [], ensure_ascii=False),
            "collected_at": collected_at or _utc_now(),
        }
        if error is not None:
            fields["error"] = str(error)
        attempts = max(1, int(self.config.page_write_attempts))
        last_error: Exception | None = None
        for _ in range(attempts):
            try:
                return self._xadd(fields)
            except Exception as exc:
                last_error = exc
                try:
                    existing_id = self._find_page_entry(run_id, source, page)
                except Exception:
                    existing_id = None
                if existing_id is not None:
                    return existing_id
        if last_error is not None:
            raise last_error
        raise RuntimeError("page publish failed")

    def read_pages(self) -> list[tuple[str, dict[str, str]]]:
        """Возвращает все накопленные page-записи потока в порядке добавления."""
        response = self._client.xrange(self.config.stream, min="-", max="+")
        entries: list[tuple[str, dict[str, str]]] = []
        for entry_id, fields in response or []:
            if fields is None:
                continue
            entry_fields = dict(fields)
            if str(entry_fields.get("kind") or "") != "page":
                continue
            entries.append((str(entry_id), entry_fields))
        return entries

    def delete_entries(self, *entry_ids: str) -> int:
        if not entry_ids:
            return 0
        return int(self._client.xdel(self.config.stream, *entry_ids))
