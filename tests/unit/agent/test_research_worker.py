from __future__ import annotations

import json
import os
import threading
import time

import pytest

import research_worker
from src.clients.redis import RedisConfig
from src.services.run_registry import RUN_KEY, RunRegistry


class FakeRL:
    def __init__(self) -> None:
        self.events: list[tuple[str, dict]] = []
        self.infos: list[str] = []
        self.errors: list[str] = []
        self.closed = False

    def emit_event(self, event_type: str, **kwargs) -> None:
        self.events.append((event_type, kwargs))

    def info(self, message: str) -> None:
        self.infos.append(message)

    def error(self, message: str, **kwargs) -> None:
        self.errors.append(message)

    def close(self) -> None:
        self.closed = True


class FakeSite:
    def __init__(self) -> None:
        self.rl = FakeRL()
        self.calls: list[tuple] = []
        self.fail_on: str | None = None
        self.started = threading.Event()
        self.release = threading.Event()

    def _maybe_block(self, name: str) -> None:
        if self.fail_on == name:
            raise RuntimeError(f"{name} boom")

    def reset_today_researches(self) -> int:
        self.calls.append(("reset_today_researches",))
        self._maybe_block("reset_today_researches")
        return 1

    def research_new_game(self, trigger: str) -> None:
        self.calls.append(("research_new_game", trigger))
        self._maybe_block("research_new_game")

    def research_upd_game(self, trigger: str) -> None:
        self.calls.append(("research_upd_game", trigger))
        self._maybe_block("research_upd_game")

    def research_letsplay(self, game_ids: list[int], trigger: str) -> None:
        self.calls.append(("research_letsplay", game_ids, trigger))
        self._maybe_block("research_letsplay")


class BlockingSite(FakeSite):
    def research_new_game(self, trigger: str) -> None:
        self.calls.append(("research_new_game", trigger))
        self.started.set()
        assert self.release.wait(2)


class LockStealingSite(FakeSite):
    def __init__(self, client, foreign_record: dict) -> None:
        super().__init__()
        self.client = client
        self.foreign_record = foreign_record

    def research_new_game(self, trigger: str) -> None:
        self.calls.append(("research_new_game", trigger))
        self.client.set(
            RUN_KEY,
            json.dumps(self.foreign_record),
            ex=60,
        )
        deadline = time.monotonic() + 2
        while time.monotonic() < deadline:
            alive = any(
                thread.name == "research-worker-heartbeat" and thread.is_alive()
                for thread in threading.enumerate()
            )
            if not alive:
                return
            time.sleep(0.001)
        raise AssertionError("heartbeat did not stop after lock loss")


def _config(tmp_path) -> dict:
    return {
        "logging": {
            "dir": str(tmp_path),
            "access_file": "access.log",
            "error_file": "error.log",
        }
    }


def _registry(fake_redis_client, clock=None) -> RunRegistry:
    return RunRegistry(
        RedisConfig(),
        client=fake_redis_client,
        clock=clock or time.time,
    )


def _factory(site: FakeSite):
    def create(config):
        return site

    return create


def test_worker_research_runs_steps_and_emits_requested(
    fake_redis_client,
    tmp_path,
):
    registry = _registry(fake_redis_client)
    pid = os.getpid()
    registry.set_pid(pid, "research")
    site = FakeSite()

    code = research_worker.run_worker(
        ["--type", "research", "--trigger", "по расписанию"],
        config=_config(tmp_path),
        registry=registry,
        site_factory=_factory(site),
    )

    assert code == 0
    assert site.calls == [
        ("research_new_game", "по расписанию"),
        ("research_upd_game", "по расписанию"),
    ]
    event_type, event = site.rl.events[0]
    assert event_type == "run.requested"
    assert event["data"] == {
        "type": "research",
        "trigger": "по расписанию",
        "reset": False,
    }
    assert RUN_KEY not in fake_redis_client.kv
    assert site.rl.closed is True


def test_worker_research_reset_clears_day_before_steps(
    fake_redis_client,
    tmp_path,
):
    registry = _registry(fake_redis_client)
    registry.set_pid(os.getpid(), "research")
    site = FakeSite()

    code = research_worker.run_worker(
        ["--type", "research", "--trigger", "принудительно", "--reset"],
        config=_config(tmp_path),
        registry=registry,
        site_factory=_factory(site),
    )

    assert code == 0
    assert site.calls == [
        ("reset_today_researches",),
        ("research_new_game", "принудительно"),
        ("research_upd_game", "принудительно"),
    ]
    assert site.rl.events[0][1]["data"]["reset"] is True


def test_worker_letsplay_passes_unique_game_ids(
    fake_redis_client,
    tmp_path,
):
    registry = _registry(fake_redis_client)
    registry.set_pid(os.getpid(), "letsplay")
    site = FakeSite()

    code = research_worker.run_worker(
        [
            "--type",
            "letsplay",
            "--trigger",
            "принудительно",
            "--game-ids",
            "[1, 2, 1]",
        ],
        config=_config(tmp_path),
        registry=registry,
        site_factory=_factory(site),
    )

    assert code == 0
    assert site.calls == [("research_letsplay", [1, 2], "принудительно")]
    event = site.rl.events[0][1]
    assert event["data"] == {
        "type": "letsplay",
        "trigger": "принудительно",
        "game_count": 2,
    }
    assert RUN_KEY not in fake_redis_client.kv


@pytest.mark.parametrize("raw", [None, "[]", "not-json", "[0]", '["1"]'])
def test_worker_rejects_letsplay_without_valid_game_ids(
    fake_redis_client,
    tmp_path,
    raw,
):
    registry = _registry(fake_redis_client)
    created: list[FakeSite] = []

    def factory(config):
        site = FakeSite()
        created.append(site)
        return site

    argv = ["--type", "letsplay"]
    if raw is not None:
        argv.extend(["--game-ids", raw])
    code = research_worker.run_worker(
        argv,
        config=_config(tmp_path),
        registry=registry,
        site_factory=factory,
    )

    assert code != 0
    assert created == []
    assert RUN_KEY not in fake_redis_client.kv


def test_worker_failure_writes_error_and_removes_own_record(
    fake_redis_client,
    tmp_path,
):
    registry = _registry(fake_redis_client)
    registry.set_pid(os.getpid(), "research")
    site = FakeSite()
    site.fail_on = "research_new_game"

    code = research_worker.run_worker(
        ["--type", "research"],
        config=_config(tmp_path),
        registry=registry,
        site_factory=_factory(site),
    )

    assert code == 1
    assert any("research_new_game boom" in message for message in site.rl.errors)
    assert RUN_KEY not in fake_redis_client.kv


def test_worker_creation_failure_writes_error_file_and_removes_record(
    fake_redis_client,
    tmp_path,
):
    registry = _registry(fake_redis_client)
    registry.set_pid(os.getpid(), "research")

    def broken_factory(config):
        raise ValueError("init failed")

    code = research_worker.run_worker(
        ["--type", "research"],
        config=_config(tmp_path),
        registry=registry,
        site_factory=broken_factory,
    )

    assert code == 1
    error_log = tmp_path / "error.log"
    assert "research_worker failed: ValueError: init failed" in error_log.read_text(
        encoding="utf-8"
    )
    assert RUN_KEY not in fake_redis_client.kv


def test_worker_heartbeat_renews_expires_while_research_runs(
    fake_redis_client,
    tmp_path,
):
    clock = [1000.0]
    registry = _registry(fake_redis_client, clock=lambda: clock[0])
    pid = os.getpid()
    registry.set_pid(pid, "research")
    clock[0] = 1030.0
    site = BlockingSite()

    result: list[int] = []
    worker_thread = threading.Thread(
        target=lambda: result.append(
            research_worker.run_worker(
                ["--type", "research"],
                config=_config(tmp_path),
                registry=registry,
                site_factory=_factory(site),
                heartbeat_interval=0.01,
            )
        ),
        daemon=True,
    )
    worker_thread.start()
    assert site.started.wait(2)
    clock[0] = 1040.0

    deadline = time.monotonic() + 2
    renewed = False
    while time.monotonic() < deadline:
        raw = fake_redis_client.kv.get(RUN_KEY)
        if raw is not None and json.loads(raw)["expires_at"] == 1070.0:
            renewed = True
            break
        time.sleep(0.01)

    site.release.set()
    worker_thread.join(timeout=2)

    assert renewed is True
    assert result == [0]
    assert RUN_KEY not in fake_redis_client.kv


def test_start_heartbeat_renews_immediately_with_work_ttl(
    fake_redis_client,
):
    assert research_worker.HEARTBEAT_INTERVAL_SECONDS == 15.0
    assert research_worker.HEARTBEAT_RETRY_SECONDS == 5.0
    clock = [1000.0]
    registry = _registry(fake_redis_client, clock=lambda: clock[0])
    pid = 4321
    registry.claim("research")
    registry.set_pid(pid, "research")
    clock[0] = 1040.0

    fatal: list[BaseException] = []
    stop_event, lost_event, thread = research_worker._start_heartbeat(
        registry,
        pid,
        interval=60.0,
        run_type="research",
        fatal_handler=fatal.append,
    )
    try:
        stored = json.loads(fake_redis_client.kv[RUN_KEY])
        assert stored["expires_at"] == 1070.0
        assert fake_redis_client.ttl[RUN_KEY] == 30.0
        assert not lost_event.is_set()
        assert fatal == []
    finally:
        stop_event.set()
        thread.join(timeout=2)


def test_heartbeat_retries_after_redis_error(fake_redis_client):
    clock = [1000.0]
    registry = _registry(fake_redis_client, clock=lambda: clock[0])
    pid = 555
    registry.set_pid(pid, "research")
    clock[0] = 1040.0
    fake_redis_client.fail_set_before_write = 1
    stop_event = threading.Event()
    lost_event = threading.Event()
    first_attempt_done = threading.Event()

    thread = threading.Thread(
        target=research_worker._heartbeat_loop,
        args=(registry, pid, stop_event, 5.0, lambda: True, lost_event),
        kwargs={
            "run_type": "research",
            "retry_interval": 0.01,
            "first_attempt_done": first_attempt_done,
        },
        daemon=True,
    )
    thread.start()
    assert first_attempt_done.wait(2)

    deadline = time.monotonic() + 2
    renewed = False
    while time.monotonic() < deadline:
        raw = fake_redis_client.kv.get(RUN_KEY)
        if raw is not None and json.loads(raw)["expires_at"] == 1070.0:
            renewed = True
            break
        time.sleep(0.01)

    stop_event.set()
    thread.join(timeout=2)

    assert renewed is True
    assert not lost_event.is_set()
    assert not thread.is_alive()
    assert fake_redis_client.ttl[RUN_KEY] == 30.0


def test_heartbeat_unexpected_error_sets_lost_and_calls_fatal_handler(
    fake_redis_client,
):
    registry = _registry(fake_redis_client)

    def broken_renew(*args, **kwargs):
        raise RuntimeError("heartbeat bug")

    registry.renew = broken_renew
    stop_event = threading.Event()
    lost_event = threading.Event()
    fatal: list[BaseException] = []
    thread = threading.Thread(
        target=research_worker._heartbeat_loop,
        args=(registry, 123, stop_event, 0.01, lambda: True, lost_event),
        kwargs={"fatal_handler": fatal.append},
        daemon=True,
    )
    thread.start()
    thread.join(timeout=2)

    assert not thread.is_alive()
    assert lost_event.is_set()
    assert len(fatal) == 1
    assert isinstance(fatal[0], RuntimeError)
    assert "heartbeat bug" in str(fatal[0])


def test_heartbeat_fatal_handler_writes_error_and_exits(
    tmp_path,
    monkeypatch,
):
    exits: list[int] = []
    monkeypatch.setattr(
        research_worker.os,
        "_exit",
        lambda code: exits.append(code),
    )
    handler = research_worker._build_heartbeat_fatal_handler(
        _config(tmp_path)
    )

    handler(RuntimeError("heartbeat boom"))

    assert exits == [1]
    text = (tmp_path / "error.log").read_text(encoding="utf-8")
    assert "research_worker heartbeat failed: RuntimeError: heartbeat boom" in text


def test_worker_aborts_with_error_when_lock_missing_before_start(
    fake_redis_client,
    tmp_path,
):
    registry = _registry(fake_redis_client)
    created: list[FakeSite] = []

    def factory(config):
        site = FakeSite()
        created.append(site)
        return site

    code = research_worker.run_worker(
        ["--type", "research"],
        config=_config(tmp_path),
        registry=registry,
        site_factory=factory,
    )

    assert code == 1
    assert created == []
    text = (tmp_path / "error.log").read_text(encoding="utf-8")
    assert "потеряна блокировка research:run" in text


def test_worker_stops_with_error_when_lock_stolen_between_steps(
    fake_redis_client,
    tmp_path,
):
    registry = _registry(fake_redis_client)
    pid = os.getpid()
    registry.claim("research")
    registry.set_pid(pid, "research")
    foreign = {
        "pid": pid + 100000,
        "type": "research",
        "expires_at": 5000.0,
    }
    site = LockStealingSite(fake_redis_client, foreign)

    code = research_worker.run_worker(
        ["--type", "research"],
        config=_config(tmp_path),
        registry=registry,
        site_factory=_factory(site),
        heartbeat_interval=0.01,
    )

    assert code == 1
    assert site.calls == [("research_new_game", "принудительно")]
    assert any(
        "потеряна блокировка research:run" in message
        for message in site.rl.errors
    )
    assert json.loads(fake_redis_client.kv[RUN_KEY]) == foreign


def test_heartbeat_stops_on_foreign_pid_and_missing_record(
    fake_redis_client,
):
    registry = _registry(fake_redis_client, clock=lambda: 1030.0)
    registry.set_pid(777, "research")
    before = fake_redis_client.kv[RUN_KEY]
    stop_event = threading.Event()
    lost_event = threading.Event()
    fatal: list[BaseException] = []

    thread = threading.Thread(
        target=research_worker._heartbeat_loop,
        args=(registry, 888, stop_event, 0.01, lambda: True, lost_event),
        kwargs={"fatal_handler": fatal.append},
        daemon=True,
    )
    thread.start()
    thread.join(timeout=2)

    assert not thread.is_alive()
    assert lost_event.is_set()
    assert fatal == []
    assert fake_redis_client.kv[RUN_KEY] == before

    fake_redis_client.delete(RUN_KEY)
    stop_event = threading.Event()
    lost_event = threading.Event()
    fatal = []
    thread = threading.Thread(
        target=research_worker._heartbeat_loop,
        args=(registry, 888, stop_event, 0.01, lambda: True, lost_event),
        kwargs={"fatal_handler": fatal.append},
        daemon=True,
    )
    thread.start()
    thread.join(timeout=2)

    assert not thread.is_alive()
    assert lost_event.is_set()
    assert fatal == []
    assert RUN_KEY not in fake_redis_client.kv
