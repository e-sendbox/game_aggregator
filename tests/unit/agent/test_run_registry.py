from __future__ import annotations

import json

from src.clients.redis import RedisConfig
from src.services.run_registry import (
    RUN_INITIAL_TTL_SECONDS,
    RUN_KEY,
    RUN_TTL_SECONDS,
    RunRegistry,
)


class Clock:
    def __init__(self, value: float = 1000.0) -> None:
        self.value = value

    def __call__(self) -> float:
        return self.value


def _registry(
    fake_redis_client,
    clock: Clock | None = None,
    *,
    initial_ttl_seconds: float | None = None,
) -> RunRegistry:
    return RunRegistry(
        RedisConfig(),
        client=fake_redis_client,
        clock=clock or Clock(),
        initial_ttl_seconds=initial_ttl_seconds,
    )


def test_claim_creates_record_with_null_pid_and_start_ttl(
    fake_redis_client,
):
    clock = Clock(1000.0)
    registry = _registry(fake_redis_client, clock)

    claimed = registry.claim("research")

    assert claimed == {
        "pid": None,
        "type": "research",
        "expires_at": 1000.0 + RUN_INITIAL_TTL_SECONDS,
    }
    stored = json.loads(fake_redis_client.kv[RUN_KEY])
    assert stored == claimed
    assert fake_redis_client.ttl[RUN_KEY] == RUN_INITIAL_TTL_SECONDS
    assert registry.get_active() == claimed


def test_expired_record_is_not_active(fake_redis_client):
    clock = Clock(1000.0)
    registry = _registry(fake_redis_client, clock)
    registry.claim("research")

    clock.value = 1000.0 + RUN_INITIAL_TTL_SECONDS

    assert registry.get_active() is None
    assert registry.read() is not None


def test_claim_uses_set_nx_and_does_not_replace_active_record(
    fake_redis_client,
):
    clock = Clock(1000.0)
    registry = _registry(fake_redis_client, clock)

    first = registry.claim("research")
    clock.value = 1001.0
    second = registry.claim("letsplay")

    assert first is not None
    assert second is None
    stored = json.loads(fake_redis_client.kv[RUN_KEY])
    assert stored["type"] == "research"
    assert stored["expires_at"] == 1000.0 + RUN_INITIAL_TTL_SECONDS


def test_set_pid_uses_start_ttl_and_renew_switches_to_work_ttl(
    fake_redis_client,
):
    clock = Clock(1000.0)
    registry = _registry(fake_redis_client, clock)

    claimed = registry.claim("letsplay")
    assert claimed is not None
    record = registry.set_pid(4242, "letsplay")
    assert record["pid"] == 4242
    assert record["expires_at"] == 1000.0 + RUN_INITIAL_TTL_SECONDS
    assert fake_redis_client.ttl[RUN_KEY] == RUN_INITIAL_TTL_SECONDS

    clock.value = 1040.0
    assert registry.renew(4242, run_type="letsplay") is True

    stored = json.loads(fake_redis_client.kv[RUN_KEY])
    assert stored == {
        "pid": 4242,
        "type": "letsplay",
        "expires_at": 1040.0 + RUN_TTL_SECONDS,
    }
    assert fake_redis_client.ttl[RUN_KEY] == RUN_TTL_SECONDS


def test_initial_ttl_can_be_overridden(fake_redis_client):
    clock = Clock(1000.0)
    registry = _registry(fake_redis_client, clock, initial_ttl_seconds=12.0)

    claimed = registry.claim("research")

    assert claimed["expires_at"] == 1012.0
    assert fake_redis_client.ttl[RUN_KEY] == 12.0

    record = registry.set_pid(77, "research")
    assert record["expires_at"] == 1012.0
    assert fake_redis_client.ttl[RUN_KEY] == 12.0

    clock.value = 1005.0
    assert registry.renew(77) is True
    assert fake_redis_client.ttl[RUN_KEY] == RUN_TTL_SECONDS
    assert json.loads(fake_redis_client.kv[RUN_KEY])["expires_at"] == 1035.0


def test_renew_does_not_touch_foreign_pid_or_create_missing_record(
    fake_redis_client,
):
    clock = Clock(1000.0)
    registry = _registry(fake_redis_client, clock)
    registry.claim("research")
    registry.set_pid(111, "research")
    before = fake_redis_client.kv[RUN_KEY]

    clock.value = 1030.0
    assert registry.renew(222) is False
    assert fake_redis_client.kv[RUN_KEY] == before

    fake_redis_client.delete(RUN_KEY)
    assert registry.renew(111) is False
    assert RUN_KEY not in fake_redis_client.kv


def test_renew_checks_run_type(fake_redis_client):
    clock = Clock(1000.0)
    registry = _registry(fake_redis_client, clock)
    registry.claim("research")
    registry.set_pid(111, "research")
    before = fake_redis_client.kv[RUN_KEY]

    assert registry.renew(111, run_type="letsplay") is False
    assert fake_redis_client.kv[RUN_KEY] == before
    assert registry.renew(111, run_type="research") is True


def test_renew_is_atomic_and_does_not_overwrite_foreign_record(
    fake_redis_client,
):
    clock = Clock(1000.0)
    registry = _registry(fake_redis_client, clock)
    registry.claim("research")
    registry.set_pid(111, "research")
    clock.value = 1030.0
    foreign = {
        "pid": 222,
        "type": "research",
        "expires_at": 5000.0,
    }

    def replace_record():
        fake_redis_client.before_pipeline_execute = None
        fake_redis_client.set(RUN_KEY, json.dumps(foreign), ex=60)

    fake_redis_client.before_pipeline_execute = replace_record
    assert registry.renew(111, run_type="research") is False
    assert json.loads(fake_redis_client.kv[RUN_KEY]) == foreign


def test_delete_only_removes_record_with_matching_pid(fake_redis_client):
    clock = Clock(1000.0)
    registry = _registry(fake_redis_client, clock)
    registry.claim("research")
    registry.set_pid(555, "research")

    assert registry.delete(999) is False
    assert registry.delete(555, run_type="letsplay") is False
    assert RUN_KEY in fake_redis_client.kv
    assert registry.delete(555, run_type="research") is True
    assert RUN_KEY not in fake_redis_client.kv
    assert registry.delete(555) is False


def test_delete_is_atomic_and_does_not_remove_foreign_record(
    fake_redis_client,
):
    clock = Clock(1000.0)
    registry = _registry(fake_redis_client, clock)
    registry.claim("research")
    registry.set_pid(555, "research")
    foreign = {
        "pid": 666,
        "type": "research",
        "expires_at": 5000.0,
    }

    def replace_record():
        fake_redis_client.before_pipeline_execute = None
        fake_redis_client.set(RUN_KEY, json.dumps(foreign), ex=60)

    fake_redis_client.before_pipeline_execute = replace_record
    assert registry.delete(555, run_type="research") is False
    assert json.loads(fake_redis_client.kv[RUN_KEY]) == foreign
