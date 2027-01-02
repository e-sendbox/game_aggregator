from __future__ import annotations

import re
from typing import Any

UTC_Z_RE = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?Z$")

FORBIDDEN_MARKER_KINDS = {"collect.completed", "collect.failed"}


def is_utc_z(value: str) -> bool:
    return bool(UTC_Z_RE.match(value or ""))


def forbidden_keys(keys: list[str], run_id: str | None = None) -> list[str]:
    result: list[str] = []
    for key in keys:
        if "collect.completed" in key or "collect.failed" in key:
            result.append(key)
        if run_id is not None and key == f"research:run:{run_id}":
            result.append(key)
        if key.startswith("research:run:") and key != "research:run":
            result.append(key)
    return result


def marker_fields(entries: list[dict[str, str]]) -> list[dict[str, str]]:
    return [
        fields
        for fields in entries
        if str(fields.get("kind") or "") in FORBIDDEN_MARKER_KINDS
    ]


def state_hash_like_keys(keys: list[str], run_id: str | None = None) -> list[str]:
    return forbidden_keys(keys, run_id)


def summary_shape_matches(summary: dict[str, Any]) -> bool:
    return set(summary) == {
        "run_id",
        "pages",
        "total_found",
        "parse_errors_total",
        "last_page",
    }
