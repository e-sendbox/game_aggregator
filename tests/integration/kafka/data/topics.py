from __future__ import annotations

import re
import uuid
from dataclasses import dataclass

TELEMETRY_TOPIC = "telemetry.runs"


@dataclass(frozen=True)
class TopicSpec:
    name: str
    partitions: int = 2
    replication_factor: int = 1


def slugify_test_name(name: str) -> str:
    text = name.lower()
    if text.startswith("test_"):
        text = text[len("test_") :]
    text = re.sub(r"[^a-z0-9]+", "-", text).strip("-")
    return text[:60] or "test"


def new_run_id() -> str:
    return uuid.uuid4().hex[:8]


def unique_topic_name(run_id: str, slug: str, index: int = 0) -> str:
    suffix = f".{index}" if index else ""
    return f"test.{run_id}.{slug}{suffix}"


def unique_group_name(
    run_id: str,
    slug: str,
    prefix: str = "test",
    index: int = 0,
) -> str:
    suffix = f"-{index}" if index else ""
    return f"{prefix}-{run_id}-{slug}{suffix}"


def foreign_group_name(run_id: str, slug: str, index: int = 0) -> str:
    return unique_group_name(run_id, slug, "foreign-integration", index)
