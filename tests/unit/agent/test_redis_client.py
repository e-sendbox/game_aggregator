from __future__ import annotations

import json

import pytest

from src.clients.redis import RedisConfig, RedisStreamClient


def test_redis_config_from_app_config_defaults_and_overrides():
    defaults = RedisConfig.from_app_config({})
    assert defaults.url == "redis://localhost:6379/0"
    assert defaults.stream == "research:collect"
    assert defaults.socket_timeout_seconds == 5.0
    assert defaults.page_write_attempts == 3
    assert defaults.run_initial_ttl_seconds == 60.0

    custom = RedisConfig.from_app_config(
        {
            "redis": {
                "url": "redis://redis:6379/1",
                "stream": "custom:collect",
                "socket_timeout_seconds": 1.5,
                "page_write_attempts": 2,
                "run_initial_ttl_seconds": 45.0,
            }
        }
    )
    assert custom.url == "redis://redis:6379/1"
    assert custom.stream == "custom:collect"
    assert custom.socket_timeout_seconds == 1.5
    assert custom.page_write_attempts == 2
    assert custom.run_initial_ttl_seconds == 45.0


def test_redis_stream_client_publishes_and_reads_only_page_entries(
    fake_redis_client,
):
    client = RedisStreamClient(
        RedisConfig(stream="research:collect"),
        client=fake_redis_client,
    )

    first_id = client.publish_page(
        "run-1",
        "listing",
        2,
        [{"slug": "game-1", "title": "Game 1"}],
        collected_at="2026-08-15T10:00:00.000Z",
        error=None,
        parse_errors=[],
    )
    client.publish_page(
        "run-1",
        "carousel",
        0,
        [],
        collected_at="2026-08-15T10:00:01.000Z",
        error="parse failed",
        parse_errors=[
            {"scope": "page", "reason": "carousel_not_found"},
            {"scope": "card", "index": 3, "reason": "missing_title"},
        ],
    )
    fake_redis_client.xadd(
        "research:collect",
        {"kind": "collect.completed", "run_id": "run-1"},
    )

    entries = fake_redis_client.streams["research:collect"]
    assert [entry[1]["kind"] for entry in entries] == [
        "page",
        "page",
        "collect.completed",
    ]
    first = entries[0][1]
    assert first["run_id"] == "run-1"
    assert first["source"] == "listing"
    assert first["page"] == "2"
    assert json.loads(first["games"]) == [
        {"slug": "game-1", "title": "Game 1"}
    ]
    assert json.loads(first["parse_errors"]) == []
    assert "error" not in first
    second = entries[1][1]
    assert second["error"] == "parse failed"
    assert json.loads(second["parse_errors"]) == [
        {"scope": "page", "reason": "carousel_not_found"},
        {"scope": "card", "index": 3, "reason": "missing_title"},
    ]

    pages = client.read_pages()
    assert [entry_id for entry_id, _ in pages] == [
        first_id,
        "2-0",
    ]

    assert client.delete_entries(first_id) == 1
    assert [entry_id for entry_id, _ in client.read_pages()] == ["2-0"]


def _client(fake_redis_client) -> RedisStreamClient:
    return RedisStreamClient(
        RedisConfig(stream="research:collect", page_write_attempts=3),
        client=fake_redis_client,
    )


def _publish(client: RedisStreamClient) -> str:
    return client.publish_page(
        "run-1",
        "listing",
        1,
        [{"slug": "game-1", "title": "Game 1"}],
        collected_at="2026-08-15T10:00:00.000Z",
    )


def test_publish_page_succeeds_after_one_failed_xadd(
    fake_redis_client,
):
    fake_redis_client.fail_xadd_before_write = 1
    client = _client(fake_redis_client)

    entry_id = _publish(client)

    entries = fake_redis_client.streams["research:collect"]
    assert len(entries) == 1
    assert entries[0][0] == entry_id
    assert fake_redis_client.xadd_attempts == 2


def test_publish_page_succeeds_on_third_attempt(fake_redis_client):
    fake_redis_client.fail_xadd_before_write = 2
    client = _client(fake_redis_client)

    entry_id = _publish(client)

    entries = fake_redis_client.streams["research:collect"]
    assert len(entries) == 1
    assert entries[0][0] == entry_id
    assert fake_redis_client.xadd_attempts == 3


def test_publish_page_raises_after_all_attempts(fake_redis_client):
    fake_redis_client.fail_xadd_before_write = 5
    client = _client(fake_redis_client)

    with pytest.raises(ConnectionError, match="redis xadd unavailable"):
        _publish(client)

    assert fake_redis_client.xadd_attempts == 3
    assert fake_redis_client.streams.get("research:collect", []) == []


def test_publish_page_does_not_duplicate_when_failed_xadd_was_persisted(
    fake_redis_client,
):
    fake_redis_client.fail_xadd_after_write = 1
    client = _client(fake_redis_client)

    entry_id = _publish(client)

    entries = fake_redis_client.streams["research:collect"]
    assert len(entries) == 1
    assert entries[0][0] == entry_id
    assert fake_redis_client.xadd_attempts == 1
