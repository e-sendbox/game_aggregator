from __future__ import annotations

import json
import sys
import threading
import time

import pytest

from src.clients.redis import RedisConfig
from src.services.run_registry import RUN_KEY, RunRegistry
from web import app as app_module


class FakeRL:
    def __init__(self) -> None:
        self.events: list[tuple[str, dict]] = []
        self.infos: list[str] = []
        self.errors: list[str] = []
        self.error_file_messages: list[str] = []

    def emit_event(self, event_type: str, **kwargs) -> None:
        self.events.append((event_type, kwargs))

    def info(self, message: str) -> None:
        self.infos.append(message)

    def error(self, message: str, **kwargs) -> None:
        self.errors.append(message)

    def write_error_file(self, message: str) -> None:
        self.error_file_messages.append(message)


class FakeWebContext:
    def __init__(self) -> None:
        self.rl = FakeRL()


class FakeProc:
    def __init__(
        self,
        pid: int = 4321,
        *,
        wait_block: bool = False,
        returncode: int | None = None,
    ) -> None:
        self.pid = pid
        self.returncode = returncode
        self.terminated = False
        self.killed = False
        self.wait_calls: list[float | None] = []
        self.wait_done = threading.Event()
        self._release = threading.Event()
        if not wait_block:
            self._release.set()

    def poll(self) -> int | None:
        return self.returncode

    def wait(self, timeout: float | None = None):
        self.wait_calls.append(timeout)
        self._release.wait(timeout if timeout is not None else 2)
        self.wait_done.set()
        return 0

    def terminate(self) -> None:
        self.terminated = True
        self._release.set()

    def kill(self) -> None:
        self.killed = True
        self._release.set()


@pytest.fixture(autouse=True)
def reset_web_globals():
    old_registry = app_module._run_registry
    old_context = app_module._web_context
    app_module._run_registry = None
    app_module._web_context = None
    try:
        yield
    finally:
        app_module._run_registry = old_registry
        app_module._web_context = old_context


@pytest.fixture
def registry(fake_redis_client) -> RunRegistry:
    reg = RunRegistry(RedisConfig(), client=fake_redis_client)
    app_module._run_registry = reg
    return reg


def _fake_popen(monkeypatch, proc: FakeProc | None = None, exc: Exception | None = None):
    calls: list[list[str]] = []

    def fake_popen(command, *args, **kwargs):
        calls.append(list(command))
        if exc is not None:
            raise exc
        return proc or FakeProc()

    monkeypatch.setattr(app_module.subprocess, "Popen", fake_popen)
    return calls


def _cmd_arg(command: list[str], name: str) -> str:
    return command[command.index(name) + 1]


def test_api_run_starts_one_worker_and_rejects_second_start(
    registry,
    fake_redis_client,
    monkeypatch,
):
    proc = FakeProc(pid=4321)
    calls = _fake_popen(monkeypatch, proc)
    before = time.time()

    first = app_module.api_run(None)
    after = time.time()

    assert first.status_code == 200
    assert json.loads(first.body) == {"pid": 4321, "type": "research"}
    assert len(calls) == 1
    command = calls[0]
    assert command[:3] == [sys.executable, "-m", "research_worker"]
    assert _cmd_arg(command, "--type") == "research"
    assert _cmd_arg(command, "--trigger") == "принудительно"
    assert "--reset" not in command
    assert "--game-ids" not in command
    stored = json.loads(fake_redis_client.kv[RUN_KEY])
    assert stored["pid"] == 4321
    assert stored["type"] == "research"
    assert before + 60.0 <= stored["expires_at"] <= after + 60.0
    assert fake_redis_client.ttl[RUN_KEY] == 60.0
    assert proc.wait_done.wait(1)

    second = app_module.api_run({})

    assert second.status_code == 409
    assert json.loads(second.body) == {}
    assert len(calls) == 1
    assert json.loads(fake_redis_client.kv[RUN_KEY])["pid"] == 4321


def test_api_run_reset_passes_flag_without_reset_in_web_process(
    registry,
    monkeypatch,
):
    proc = FakeProc(pid=4322)
    calls = _fake_popen(monkeypatch, proc)

    response = app_module.api_run({"reset": True})

    assert response.status_code == 200
    assert json.loads(response.body) == {"pid": 4322, "type": "research"}
    assert len(calls) == 1
    command = calls[0]
    assert _cmd_arg(command, "--type") == "research"
    assert "--reset" in command
    assert "--game-ids" not in command


def test_api_run_popen_error_deletes_record_and_returns_500(
    registry,
    fake_redis_client,
    monkeypatch,
):
    _fake_popen(monkeypatch, exc=OSError("python not found"))
    ctx = FakeWebContext()
    app_module._web_context = ctx

    response = app_module.api_run({})

    assert response.status_code == 500
    assert json.loads(response.body) == {}
    assert RUN_KEY not in fake_redis_client.kv
    assert any("api/run start failed" in message for message in ctx.rl.error_file_messages)


def test_api_run_pid_write_error_terminates_worker_and_deletes_record(
    registry,
    fake_redis_client,
    monkeypatch,
):
    proc = FakeProc(pid=4323, wait_block=True)
    calls = _fake_popen(monkeypatch, proc)
    ctx = FakeWebContext()
    app_module._web_context = ctx

    def fail_set_pid(*args, **kwargs):
        raise RuntimeError("redis write failed")

    monkeypatch.setattr(registry, "set_pid", fail_set_pid)

    response = app_module.api_run({})

    assert response.status_code == 500
    assert json.loads(response.body) == {}
    assert len(calls) == 1
    assert proc.terminated is True
    assert proc.killed is False
    assert proc.wait_calls
    assert RUN_KEY not in fake_redis_client.kv


def test_api_run_fast_exit_before_pid_registration_cleans_record_and_allows_retry(
    registry,
    fake_redis_client,
    monkeypatch,
):
    dead = FakeProc(pid=4330, returncode=1)
    live = FakeProc(pid=4331)
    processes = [dead, live]
    calls: list[list[str]] = []

    def fake_popen(command, *args, **kwargs):
        calls.append(list(command))
        return processes.pop(0)

    monkeypatch.setattr(app_module.subprocess, "Popen", fake_popen)
    ctx = FakeWebContext()
    app_module._web_context = ctx

    first = app_module.api_run({})

    assert first.status_code == 500
    assert json.loads(first.body) == {}
    assert RUN_KEY not in fake_redis_client.kv
    assert any(
        "api/run start failed" in message
        and "exited before PID registration" in message
        for message in ctx.rl.error_file_messages
    )

    second = app_module.api_run({})

    assert second.status_code == 200
    assert json.loads(second.body) == {"pid": 4331, "type": "research"}
    assert len(calls) == 2
    stored = json.loads(fake_redis_client.kv[RUN_KEY])
    assert stored["pid"] == 4331
    assert stored["type"] == "research"
    assert live.wait_done.wait(1)


def test_api_letsplay_run_passes_game_ids_and_rejects_active(
    registry,
    fake_redis_client,
    monkeypatch,
):
    proc = FakeProc(pid=4324)
    calls = _fake_popen(monkeypatch, proc)

    response = app_module.api_letsplay_run({"game_ids": ["1", 2, "2"]})

    assert response.status_code == 200
    assert json.loads(response.body) == {"pid": 4324, "type": "letsplay"}
    assert len(calls) == 1
    command = calls[0]
    assert _cmd_arg(command, "--type") == "letsplay"
    assert _cmd_arg(command, "--trigger") == "принудительно"
    assert json.loads(_cmd_arg(command, "--game-ids")) == [1, 2]
    stored = json.loads(fake_redis_client.kv[RUN_KEY])
    assert stored["type"] == "letsplay"
    assert stored["pid"] == 4324

    second = app_module.api_letsplay_run({"game_ids": [3]})

    assert second.status_code == 409
    assert json.loads(second.body) == {}
    assert len(calls) == 1


@pytest.mark.parametrize(
    "payload",
    [
        None,
        {},
        {"game_ids": []},
        {"game_ids": None},
        {"game_ids": ["abc"]},
        {"game_ids": [0]},
        {"game_ids": [True]},
    ],
)
def test_api_letsplay_run_invalid_game_ids_returns_400_without_redis(
    payload,
    registry,
    fake_redis_client,
    monkeypatch,
):
    calls = _fake_popen(monkeypatch)
    ops_before = list(fake_redis_client.ops)

    response = app_module.api_letsplay_run(payload)

    assert response.status_code == 400
    assert calls == []
    assert fake_redis_client.ops == ops_before
    assert RUN_KEY not in fake_redis_client.kv


def test_api_run_active_returns_active_record(registry):
    record = registry.set_pid(321, "letsplay")

    response = app_module.api_run_active()

    assert response.status_code == 200
    body = json.loads(response.body)
    assert body["pid"] == 321
    assert body["type"] == "letsplay"
    assert body["expires_at"] == record["expires_at"]
    assert isinstance(body["now"], float)
    assert body["expires_at"] > body["now"]


def test_api_run_active_returns_nulls_without_record_or_after_expiry(
    registry,
    fake_redis_client,
):
    response = app_module.api_run_active()
    body = json.loads(response.body)
    assert body["pid"] is None
    assert body["type"] is None
    assert body["expires_at"] is None
    assert isinstance(body["now"], float)

    fake_redis_client.set(
        RUN_KEY,
        json.dumps({
            "pid": 10,
            "type": "research",
            "expires_at": time.time() - 5,
        }),
        ex=60,
    )
    response = app_module.api_run_active()
    body = json.loads(response.body)
    assert body["pid"] is None
    assert body["type"] is None
    assert body["expires_at"] is None
    assert isinstance(body["now"], float)


def test_scheduled_run_skips_when_active_record_exists(
    registry,
    fake_redis_client,
    monkeypatch,
):
    registry.set_pid(123, "letsplay")
    ctx = FakeWebContext()
    app_module._web_context = ctx
    calls = _fake_popen(monkeypatch)

    app_module._scheduled_run()

    assert calls == []
    assert json.loads(fake_redis_client.kv[RUN_KEY])["pid"] == 123
    assert ctx.rl.infos == ["schedule skip: active pid=123 type=letsplay"]
    event_type, event = ctx.rl.events[-1]
    assert event_type == "run.skipped"
    assert event["message"] == "schedule skip: active pid=123 type=letsplay"
    assert event["data"] == {
        "reason": "active",
        "pid": 123,
        "type": "letsplay",
    }
    assert "busy" not in event["message"]
    assert "process" not in event["message"]
    assert "busy" not in event["data"]
    assert "process" not in event["data"]


def test_scheduled_run_starts_worker_with_schedule_trigger(
    registry,
    fake_redis_client,
    monkeypatch,
):
    proc = FakeProc(pid=4325)
    calls = _fake_popen(monkeypatch, proc)
    monkeypatch.setattr(
        app_module,
        "_load_config",
        lambda: {"schedule": {"cron": "0 * * * *"}},
    )
    ctx = FakeWebContext()
    app_module._web_context = ctx

    app_module._scheduled_run()

    assert len(calls) == 1
    command = calls[0]
    assert _cmd_arg(command, "--type") == "research"
    assert _cmd_arg(command, "--trigger") == "по расписанию"
    assert "--reset" not in command
    stored = json.loads(fake_redis_client.kv[RUN_KEY])
    assert stored["pid"] == 4325
    assert stored["type"] == "research"
    assert "schedule run: started" in ctx.rl.infos
    event_type, event = ctx.rl.events[-1]
    assert event_type == "run.scheduled"
    assert event["data"] == {"cron": "0 * * * *"}


def test_old_status_and_events_routes_are_removed():
    paths = {route.path for route in app_module.app.routes}
    assert "/api/run/status" not in paths
    assert "/api/events" not in paths
    assert "/api/run/active" in paths
    assert "/api/activity/stream" in paths
