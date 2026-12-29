from __future__ import annotations

import json
from typing import Any

from tests.integration.new_game.clients.redis_admin import RedisAdmin
from tests.integration.new_game.data.expected import forbidden_keys, marker_fields
from tests.integration.new_game.data.records import PageRecord, decode_page_record, summarize_pages


class RedisSteps:
    def __init__(self, admin: RedisAdmin, stream: str = "research:collect") -> None:
        self.admin = admin
        self.stream = stream

    def clear(self) -> None:
        self.admin.flush()

    def page_records(self) -> list[PageRecord]:
        return [decode_page_record(fields) for fields in self.admin.page_entries(self.stream)]

    def page_records_for_run(self, run_id: str) -> list[PageRecord]:
        return [r for r in self.page_records() if r.run_id == run_id]

    def page_by_source(self, source: str, page: int | None = None) -> list[PageRecord]:
        result = [r for r in self.page_records() if r.source == source]
        if page is not None:
            result = [r for r in result if r.page == page]
        return result

    def first_page(self, source: str, page: int | None = None) -> PageRecord | None:
        items = self.page_by_source(source, page)
        return items[0] if items else None

    def raw_stream_entries(self) -> list[dict[str, str]]:
        return self.admin.all_entries(self.stream)

    def summary_from_pages(self, records: list[PageRecord] | None = None) -> dict[str, int]:
        return summarize_pages(records if records is not None else self.page_records())

    def keys(self) -> list[str]:
        return self.admin.keys()

    def forbidden_keys(self, run_id: str | None = None) -> list[str]:
        return forbidden_keys(self.admin.keys(), run_id)

    def markers(self) -> list[dict[str, str]]:
        return marker_fields(self.raw_stream_entries())

    def state_hash_like_keys(self, run_id: str | None = None) -> list[str]:
        return [k for k in self.admin.keys() if k.startswith("research:run:") or k in (
            f"research:run:{run_id}",
            "collect.completed",
            "collect.failed",
        )]

    def run_lock_raw(self) -> dict[str, Any] | None:
        raw = self.admin.get("research:run")
        if raw is None:
            return None
        try:
            return json.loads(raw)
        except Exception:
            return None

    def run_lock_exists(self) -> bool:
        return self.admin.exists("research:run")

    def run_lock_ttl(self) -> int:
        return self.admin.ttl("research:run")

    def wait_for_pages(self, count: int, timeout: float = 5.0) -> list[PageRecord]:
        self.admin.wait_for_pages(count, stream=self.stream, timeout=timeout)
        return self.page_records()

    def wait_for_lock_absent(self, timeout: float = 5.0) -> bool:
        return self.admin.wait_for_key_absent("research:run", timeout=timeout)

    def wait_for_lock(self, timeout: float = 5.0) -> dict[str, Any] | None:
        self.admin.wait_for_key("research:run", timeout=timeout)
        return self.run_lock_raw()

    def wait_for_stream_empty(self, timeout: float = 5.0) -> bool:
        return self.admin.wait_for_stream_empty(stream=self.stream, timeout=timeout)

    def keys_absent(self, key: str, timeout: float = 5.0) -> bool:
        return self.admin.wait_for_key_absent(key, timeout=timeout)
