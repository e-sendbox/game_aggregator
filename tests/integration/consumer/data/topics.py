from __future__ import annotations

import re

LOGICAL_TOPIC_KEYS = (
    "runs",
    "game_cards",
    "comments",
    "analyses",
    "letsplays",
    "errors",
)


def slugify_test_name(name: str) -> str:
    text = name.lower()
    if text.startswith("test_"):
        text = text[len("test_") :]
    text = re.sub(r"[^a-z0-9]+", "-", text).strip("-")
    return text[:50] or "test"


def unique_topic_name(run_id: str, slug: str, key: str) -> str:
    return f"test.{run_id}.{slug}.{key}"


def unique_group_name(run_id: str, slug: str) -> str:
    return f"consumer-{run_id}-{slug}"
