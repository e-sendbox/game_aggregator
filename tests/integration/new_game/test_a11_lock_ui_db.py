from __future__ import annotations

import json
import os
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path

import pytest
from qase.pytest import qase

import research_worker
from src.clients.redis import RedisConfig
from src.processors.site_researcher import SiteResearcher
from src.services.run_registry import RunRegistry
from src.utils.logger import RunLogger
from tests.integration.new_game.data import pages
from tests.integration.new_game.steps.collect_steps import RecordingWorker


pytestmark = [pytest.mark.integration, pytest.mark.new_game]


def _today():
    return datetime.now(timezone.utc).date()


def _error_log_text(config) -> str:
    path = Path(config["logging"]["dir"]) / config["logging"]["error_file"]
    return path.read_text(encoding="utf-8") if path.exists() else ""


def _make_logger(config):
    return RunLogger(
        config["logging"]["dir"],
        config["logging"]["access_file"],
        config["logging"]["error_file"],
    )


class BlockingSite:
    def __init__(self, rl, started: threading.Event, release: threading.Event) -> None:
        self.rl = rl
        self.started = started
        self.release = release
        self.calls: list[tuple] = []

    def research_new_game(self, trigger: str) -> None:
        self.calls.append(("research_new_game", trigger))
        self.started.set()
        assert self.release.wait(timeout=5.0)

    def research_upd_game(self, trigger: str) -> None:
        self.calls.append(("research_upd_game", trigger))


class ReplacingSite:
    def __init__(self, rl, registry: RunRegistry, redis_admin) -> None:
        self.rl = rl
        self.registry = registry
        self.redis_admin = redis_admin
        self.calls: list[tuple] = []
        self.b_record: dict | None = None
        self.b_raw: str | None = None

    def research_new_game(self, trigger: str) -> None:
        self.calls.append(("research_new_game", trigger))
        self.registry.set_pid(222, "research")
        self.b_record = self.registry.read()
        self.b_raw = self.redis_admin.get("research:run")
        time.sleep(0.3)

    def research_upd_game(self, trigger: str) -> None:
        self.calls.append(("research_upd_game", trigger))


@qase.id(212)
def test_t053_concurrent_api_and_schedule_launch_only_one_worker(
    api_client,
    api_steps,
    redis_admin,
):
    factory = api_client.use_fake_popen()
    barrier = threading.Barrier(2)

    def call_api():
        barrier.wait(timeout=5)
        return api_steps.post_run({})

    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [pool.submit(call_api), pool.submit(call_api)]
        responses = [future.result(timeout=10) for future in futures]

    statuses = sorted(response.status_code for response in responses)
    assert statuses == [200, 409]
    winner = next(response for response in responses if response.status_code == 200)
    loser = next(response for response in responses if response.status_code == 409)
    assert loser.body == {}
    winner_pid = winner.body["pid"]
    assert winner.body["type"] == "research"
    assert len(factory.commands) == 1
    assert len(factory.processes) == 1
    assert factory.processes[0].pid == winner_pid

    raw = json.loads(redis_admin.get("research:run"))
    assert raw["pid"] == winner_pid
    assert raw["type"] == "research"
    now = time.time()
    assert 50.0 <= raw["expires_at"] - now <= 65.0
    active = api_steps.get_active()
    assert active.status_code == 200
    assert active.body["pid"] == winner_pid
    assert active.body["type"] == "research"
    assert active.body["expires_at"] == raw["expires_at"]
    assert active.body["now"] <= active.body["expires_at"]

    api_steps.run_scheduled()

    assert len(factory.commands) == 1
    assert redis_admin.get("research:run") == json.dumps(
        raw, ensure_ascii=False, separators=(",", ":")
    )
    access_log = (
        Path(api_client.config["logging"]["dir"])
        / api_client.config["logging"]["access_file"]
    ).read_text(encoding="utf-8")
    assert "schedule skip: active" in access_log
    skipped = [
        kwargs
        for event_type, kwargs in api_client.web_context.rl.events
        if event_type == "run.skipped"
    ]
    assert len(skipped) == 1
    assert skipped[0]["data"]["reason"] == "active"
    assert skipped[0]["data"]["pid"] == winner_pid


@qase.id(213)
def test_t054_failed_start_before_pid_leaves_no_false_lock(
    api_client,
    api_steps,
    new_game_config,
    redis_admin,
):
    factory = api_client.use_fake_popen()
    factory.queue_dead(returncode=1)

    first = api_steps.post_run({})

    assert first.status_code == 500
    assert first.body == {}
    error_text = _error_log_text(new_game_config)
    assert "api/run start failed" in error_text
    assert "exited before PID registration" in error_text
    assert redis_admin.exists("research:run") is False
    assert api_steps.get_active().body["pid"] is None
    assert len(factory.commands) == 1

    second = api_steps.post_run({})

    assert second.status_code == 200
    assert second.body["type"] == "research"
    second_pid = second.body["pid"]
    assert len(factory.commands) == 2
    record = json.loads(redis_admin.get("research:run"))
    assert record["pid"] == second_pid
    assert record["type"] == "research"
    assert api_steps.get_active().body["pid"] == second_pid

    # Сценарий аварийного завершения веба до первого renew: стартовый TTL истекает.
    api_client.registry.delete(second_pid, run_type="research")
    factory.processes[-1].finish(0)
    short_registry = RunRegistry(
        RedisConfig.from_app_config(new_game_config),
        initial_ttl_seconds=1.0,
    )
    api_client.app_module._run_registry = short_registry
    api_client.registry = short_registry
    claimed = short_registry.claim("research")
    assert claimed is not None
    assert redis_admin.exists("research:run") is True
    redis_admin.wait_for_key_absent("research:run", timeout=3.0)

    third = api_steps.post_run({})
    assert third.status_code == 200
    assert third.body["type"] == "research"
    assert json.loads(redis_admin.get("research:run"))["pid"] == third.body["pid"]


@qase.id(214)
def test_t055_late_renew_of_old_run_does_not_capture_new_lock(
    new_game_config,
    redis_admin,
):
    registry = RunRegistry(
        RedisConfig.from_app_config(new_game_config),
        initial_ttl_seconds=30.0,
        ttl_seconds=10.0,
    )
    pid_a = os.getpid()
    registry.set_pid(pid_a, "research")
    rl = _make_logger(new_game_config)
    started = threading.Event()
    release = threading.Event()
    site = BlockingSite(rl, started, release)
    code_holder: dict[str, int] = {}

    def run_worker() -> None:
        code_holder["code"] = research_worker.run_worker(
            ["--type", "research", "--trigger", "тест"],
            config=new_game_config,
            registry=registry,
            site_factory=lambda config: site,
            heartbeat_interval=0.1,
            heartbeat_retry_interval=0.1,
        )

    thread = threading.Thread(target=run_worker, daemon=True)
    thread.start()
    assert started.wait(timeout=5.0)

    registry.set_pid(222, "research")
    raw_b = redis_admin.get("research:run")
    assert raw_b is not None
    assert registry.renew(pid_a, run_type="research") is False
    assert redis_admin.get("research:run") == raw_b

    time.sleep(0.3)
    release.set()
    thread.join(timeout=5.0)

    assert not thread.is_alive()
    assert code_holder["code"] == 1
    assert site.calls == [("research_new_game", "тест")]
    assert "потеряна блокировка research:run" in _error_log_text(new_game_config)
    assert redis_admin.get("research:run") == raw_b
    record = json.loads(raw_b)
    assert record["pid"] == 222
    assert record["type"] == "research"
    assert record["expires_at"] > time.time()
    assert registry.get_active()["pid"] == 222


@qase.id(215)
def test_t056_old_worker_cleanup_does_not_delete_new_lock(
    new_game_config,
    redis_admin,
):
    registry = RunRegistry(
        RedisConfig.from_app_config(new_game_config),
        initial_ttl_seconds=30.0,
        ttl_seconds=10.0,
    )
    registry.set_pid(os.getpid(), "research")
    rl = _make_logger(new_game_config)
    site = ReplacingSite(rl, registry, redis_admin)

    code = research_worker.run_worker(
        ["--type", "research", "--trigger", "тест"],
        config=new_game_config,
        registry=registry,
        site_factory=lambda config: site,
        heartbeat_interval=0.1,
        heartbeat_retry_interval=0.1,
    )

    assert code == 1
    assert site.calls == [("research_new_game", "тест")]
    assert site.b_record is not None
    assert site.b_raw is not None
    assert site.b_record["pid"] == 222
    assert registry.read() == site.b_record
    assert redis_admin.get("research:run") == site.b_raw
    assert registry.get_active()["pid"] == 222
    assert "потеряна блокировка research:run" in _error_log_text(new_game_config)


@qase.id(216)
def test_t057_heartbeat_thread_crash_exits_worker_and_expires_lock(
    new_game_config,
    emulator,
    emulator_gate,
    redis_steps,
    worker_steps,
    db_steps,
    run_registry,
):
    new_game_config["redis"]["run_initial_ttl_seconds"] = 30.0
    emulator.serve_home([], {}, gate=emulator_gate())
    process = worker_steps.start(
        extra_args=[
            "--initial-ttl",
            "30",
            "--ttl",
            "2",
            "--heartbeat-interval",
            "0.2",
            "--heartbeat-retry-interval",
            "0.2",
            "--heartbeat-fail-after",
            "1",
        ]
    )
    code = worker_steps.wait(process, timeout=35.0)

    assert code == 1, process.stderr
    error_text = worker_steps.read_error_log()
    assert "heartbeat failed" in error_text
    assert "injected heartbeat failure" in error_text
    record = redis_steps.run_lock_raw()
    assert record is not None
    assert record["pid"] == process.pid
    assert record["type"] == "research"
    assert record["expires_at"] > time.time()
    assert redis_steps.forbidden_keys() == []
    assert redis_steps.markers() == []
    assert db_steps.counts()["researches"] == 0
    assert db_steps.counts()["collect_runs"] == 0
    assert db_steps.counts()["games"] == 0
    assert all(path == "/game/" for path in emulator.requests())
    assert redis_admin_wait_absent(redis_steps, timeout=4.0)
    assert run_registry.claim("research") is not None
    run_registry.delete(None)


def redis_admin_wait_absent(redis_steps, timeout: float = 4.0) -> bool:
    return redis_steps.wait_for_lock_absent(timeout=timeout)


@qase.id(217)
def test_t058_concurrent_web_requests_and_research_writes_no_database_errors(
    site_researcher,
    external_stubs,
    emulator,
    emulator_gate,
    api_client,
    db_reader,
    db_steps,
):
    today = _today()
    site_researcher.config["research"]["max_pages"] = 1
    external_stubs["pw"].platform_options = ["PC"]
    external_stubs["pw"].reviews_by_type = {
        "user": pages.user_reviews_html(
            [{"author": "user1", "quote": "Great game", "date": "Dec 29, 2026"}]
        ),
        "critic": pages.user_reviews_html(
            [{"author": "critic1", "quote": "Good game", "date": "Dec 29, 2026"}]
        ),
    }
    seed_id = db_reader.seed_research()
    slugs = [f"concurrent-{index}" for index in range(4)]
    emulator.serve_empty_home()
    emulator.serve_listing(
        1,
        [pages.listing_card(slug, f"Game {slug}", today) for slug in slugs],
    )
    gate = emulator_gate()
    for index, slug in enumerate(slugs):
        emulator.serve_game_page(
            slug,
            delay=0.05,
            gate=gate if index == 0 else None,
        )

    research_outcome: dict[str, object] = {}

    def run_research() -> None:
        try:
            site_researcher.research_new_game("тест")
            site_researcher.research_upd_game("тест")
        except BaseException as exc:  # noqa: BLE001
            research_outcome["error"] = exc

    thread = threading.Thread(target=run_research, daemon=True)
    thread.start()
    assert gate.arrived.wait(timeout=10.0)

    responses = []

    def web_batch(count: int) -> None:
        for _ in range(count):
            for path in (
                "/",
                "/api/games",
                "/api/researches",
                "/api/bell",
                "/api/research-games",
                "/api/bell-letsplay",
            ):
                responses.append((path, api_client.get(path)))
            responses.append(
                (
                    f"/api/researches/{seed_id}/processed",
                    api_client.post(f"/api/researches/{seed_id}/processed"),
                )
            )

    web_batch(4)
    gate.open()
    web_batch(12)
    thread.join(timeout=20.0)
    assert not thread.is_alive()
    assert "error" not in research_outcome, research_outcome.get("error")
    assert responses
    assert all(response.status_code == 200 for _path, response in responses)
    assert api_client.web_context.rl.errors == []
    assert "database is locked" not in _error_log_text(site_researcher.config).lower()

    counts = db_steps.counts()
    assert counts["games"] == 4
    assert counts["comments"] > 0
    assert counts["analyses"] > 0
    assert db_reader.research(seed_id).people_processed is True
    researches = db_reader.researches()
    new_research = next(r for r in researches if r.id != seed_id)
    assert new_research.ended_at is not None
    listed = api_client.get("/api/researches")
    assert listed.status_code == 200
    assert any(row["id"] == new_research.id for row in listed.json())
    research_games = api_client.get("/api/research-games").json()
    assert sorted(game["title"] for game in research_games["games"]) == sorted(
        f"Game {slug}" for slug in slugs
    )
    page = api_client.get(f"/?research={new_research.id}")
    assert page.status_code == 200
    assert "Game concurrent-0" in page.text


@qase.id(218)
def test_t059_stale_responses_and_status_failures_do_not_block_buttons_forever(
    ui_steps,
    run_registry,
    redis_admin,
):
    ui_steps.goto_main()
    # Реальное активное состояние Redis блокирует кнопки.
    run_registry.set_pid(555, "letsplay")
    ui_steps.call_refresh()
    states = ui_steps.wait_for_buttons(disabled=True)
    assert states["run"]["disabled"] is True
    assert states["lp"]["disabled"] is True
    assert "Поиск летсплеев" in states["lp"]["title"]

    # Удаляем запись из Redis, но первая проверка статуса временно падает.
    run_registry.delete(555, run_type="letsplay")
    ui_steps.install_fetch_control()
    ui_steps.fail_next_active_checks(1)
    ui_steps.call_refresh()
    time.sleep(0.2)
    states = ui_steps.button_states()
    assert states["run"]["disabled"] is True
    calls_before = ui_steps.active_calls()
    ui_steps.wait_for_active_calls(calls_before + 1, timeout_ms=7000)
    states = ui_steps.wait_for_buttons(disabled=False, timeout_ms=3000)
    assert states["run"]["disabled"] is False
    assert states["lp"]["disabled"] is False

    # Переставленные ответы: устаревший активный ответ приходит после свежего inactive.
    ui_steps.set_manual_active(True)
    ui_steps.call_refresh()
    ui_steps.call_refresh()
    deadline = time.monotonic() + 3.0
    while ui_steps.pending_active_count() < 2 and time.monotonic() < deadline:
        time.sleep(0.02)
    assert ui_steps.pending_active_count() == 2
    now = time.time()
    ui_steps.resolve_pending_active(
        1,
        {"pid": None, "type": None, "expires_at": None, "now": now},
    )
    time.sleep(0.15)
    ui_steps.resolve_pending_active(
        0,
        {"pid": 777, "type": "research", "expires_at": now + 30.0, "now": now},
    )
    time.sleep(0.2)
    states = ui_steps.button_states()
    assert states["run"]["disabled"] is False
    assert states["lp"]["disabled"] is False

    # Финальное состояние соответствует реальному состоянию Redis.
    ui_steps.set_manual_active(False)
    ui_steps.restore_fetch()
    run_registry.set_pid(888, "research")
    ui_steps.call_refresh()
    assert ui_steps.wait_for_buttons(disabled=True)["run"]["disabled"] is True
    run_registry.delete(888, run_type="research")
    ui_steps.call_refresh()
    assert ui_steps.wait_for_buttons(disabled=False)["run"]["disabled"] is False


@qase.id(219)
def test_t060_heartbeat_delay_past_ttl_allows_new_run_and_old_run_fails(
    new_game_config,
    redis_admin,
    api_client,
    api_steps,
):
    factory = api_client.use_fake_popen()
    registry_a = RunRegistry(
        RedisConfig.from_app_config(new_game_config),
        initial_ttl_seconds=30.0,
        ttl_seconds=1.0,
    )
    pid_a = os.getpid()
    registry_a.set_pid(pid_a, "research")
    rl = _make_logger(new_game_config)
    started = threading.Event()
    release = threading.Event()
    site = BlockingSite(rl, started, release)
    code_holder: dict[str, int] = {}
    start_time = time.monotonic()

    def run_worker() -> None:
        code_holder["code"] = research_worker.run_worker(
            ["--type", "research", "--trigger", "тест"],
            config=new_game_config,
            registry=registry_a,
            site_factory=lambda config: site,
            heartbeat_interval=3.0,
            heartbeat_retry_interval=0.2,
        )

    thread = threading.Thread(target=run_worker, daemon=True)
    thread.start()
    assert started.wait(timeout=5.0)
    assert redis_admin.wait_for_key_absent("research:run", timeout=3.0)
    assert registry_a.get_active() is None

    second = api_steps.post_run({})
    assert second.status_code == 200
    b_pid = second.body["pid"]
    raw_b = redis_admin.get("research:run")
    assert raw_b is not None
    assert json.loads(raw_b)["pid"] == b_pid
    assert len(factory.commands) == 1

    remaining = start_time + 3.6 - time.monotonic()
    if remaining > 0:
        time.sleep(remaining)
    release.set()
    thread.join(timeout=5.0)

    assert not thread.is_alive()
    assert code_holder["code"] == 1
    assert site.calls == [("research_new_game", "тест")]
    assert "потеряна блокировка research:run" in _error_log_text(new_game_config)
    assert redis_admin.get("research:run") == raw_b
    assert registry_a.get_active()["pid"] == b_pid
