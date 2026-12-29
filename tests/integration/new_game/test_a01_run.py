from __future__ import annotations

import json
import os
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest
import yaml
from qase.pytest import qase

from src.clients.metacritic import MetacriticClient
from src.clients.redis import RedisConfig, RedisStreamClient
from src.services.researcher_service import ResearcherService
from src.utils.logger import RunLogger
from tests.integration.new_game.data import expected, pages
from tests.integration.new_game.data.config_factory import (
    REPO_ROOT,
    build_new_game_config,
    save_config,
)


pytestmark = [pytest.mark.integration, pytest.mark.new_game]


def _today():
    return datetime.now(timezone.utc).date()


def _real_research_settings():
    path = REPO_ROOT / "config.yaml"
    if not path.exists():
        path = REPO_ROOT / "config.example.yaml"
    try:
        data = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    except Exception:
        data = {}
    research = dict(data.get("research") or {})
    http = dict(data.get("http") or {})
    return {
        "list_url": research.get(
            "list_url",
            "https://www.metacritic.com/browse/game/all/all/all-time/new/",
        ),
        "max_pages": int(research.get("max_pages", 10)),
        "days_back": int(research.get("days_back", 1)),
        "timeout": float(http.get("timeout", 30)),
        "pause_between_requests": float(http.get("pause_between_requests", 0.0)),
        "request_attempts": int(http.get("request_attempts", 3)),
        "user_agent": str(
            http.get(
                "user_agent",
                "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
            )
        ),
    }


@qase.id(160)
@pytest.mark.live
def test_t001_live_collect_real_metacritic_pages_and_summary(
    tmp_path: Path,
    temp_db,
    external_stubs,
    redis_test_url: str,
    redis_steps,
    redis_admin,
):
    if os.environ.get("RUN_LIVE") != "1":
        pytest.skip("live-тест: запускается только с RUN_LIVE=1")
    settings = _real_research_settings()
    config = build_new_game_config(
        emulator_url="https://www.metacritic.com",
        db_path=tmp_path / "live.db",
        redis_url=redis_test_url,
        log_dir=tmp_path / "logs",
        config_path=tmp_path / "live-config.yaml",
        max_pages=settings["max_pages"],
        days_back=settings["days_back"],
        request_attempts=settings["request_attempts"],
        http_timeout=settings["timeout"],
        pause_between_requests=settings["pause_between_requests"],
    )
    config["research"]["list_url"] = settings["list_url"]
    config["http"]["user_agent"] = settings["user_agent"]
    rl = RunLogger(
        config["logging"]["dir"],
        config["logging"]["access_file"],
        config["logging"]["error_file"],
    )
    mc = MetacriticClient(config, rl)
    redis_client = RedisStreamClient(RedisConfig.from_app_config(config))
    service = ResearcherService(
        config,
        temp_db,
        mc,
        rl,
        external_stubs["pw"],
        external_stubs["llm"],
        external_stubs["ytdlp"],
        redis_client=redis_client,
    )
    today = _today()
    days_back = config["research"]["days_back"]
    run_id = "run-live-t001"
    try:
        summary = service.collect_to_redis(run_id, today, days_back=days_back)
    finally:
        rl.close()

    assert expected.summary_shape_matches(summary)
    assert summary["run_id"] == run_id
    assert summary["pages"] >= 1
    page_records = redis_steps.page_records_for_run(run_id)
    assert len(page_records) == summary["pages"]
    assert summary["total_found"] == sum(len(p.games) for p in page_records)
    assert summary["parse_errors_total"] == sum(len(p.parse_errors) for p in page_records)
    listing_pages = [p for p in page_records if p.source == "listing"]
    assert listing_pages
    assert summary["last_page"] == max(p.page for p in listing_pages)
    window_start = today - timedelta(days=days_back - 1)
    for page in page_records:
        assert expected.is_utc_z(page.collected_at), page.collected_at
        assert isinstance(page.parse_errors, list)
        if page.source == "listing":
            for game in page.games:
                release_date = game["release_date_list"]
                assert release_date is not None
                value = datetime.strptime(release_date, "%Y-%m-%d").date()
                assert window_start <= value <= today
    assert redis_steps.forbidden_keys(run_id) == []
    assert redis_steps.markers() == []
    assert all(entry.get("kind") == "page" for entry in redis_steps.raw_stream_entries())


@qase.id(161)
def test_t002_api_starts_process_manages_lock_heartbeat_and_reset(
    new_game_config,
    emulator,
    emulator_gate,
    api_client,
    api_steps,
    redis_admin,
    db_reader,
):
    today = _today()
    new_game_config["research"]["max_pages"] = 1
    emulator.serve_empty_home()
    gate = emulator_gate()
    emulator.serve_listing(
        1,
        [pages.listing_card("api-game", "API Game", today)],
        gate=gate,
    )
    emulator.serve_game_page("api-game")
    launcher = api_client.use_harness_popen()

    first = api_steps.post_run({})
    assert first.status_code == 200
    assert first.body["type"] == "research"
    first_pid = first.body["pid"]
    assert len(launcher.commands) == 1
    assert launcher.commands[0][:3] == [__import__("sys").executable, "-m", "research_worker"]
    assert "--type" in launcher.commands[0]
    assert "research" in launcher.commands[0]
    assert "--reset" not in launcher.commands[0]

    immediate = json.loads(redis_admin.get("research:run"))
    assert immediate["pid"] == first_pid
    assert immediate["type"] == "research"
    assert 50.0 <= immediate["expires_at"] - time.time() <= 65.0
    active_initial = api_steps.get_active()
    assert active_initial.status_code == 200
    assert active_initial.body["pid"] == first_pid
    assert active_initial.body["type"] == "research"
    assert active_initial.body["expires_at"] == immediate["expires_at"]

    assert gate.arrived.wait(timeout=35.0), "worker did not reach listing request"
    time.sleep(0.2)
    renewed = json.loads(redis_admin.get("research:run"))
    assert renewed["pid"] == first_pid
    assert renewed["type"] == "research"
    assert 20.0 <= renewed["expires_at"] - time.time() <= 31.0
    assert 25 <= redis_admin.ttl("research:run") <= 31
    gate.open()
    code = launcher.wait_process(first_pid, timeout=35.0)
    assert code == 0
    assert redis_admin.exists("research:run") is False
    assert redis_admin.page_entries() == []
    active_after = api_steps.get_active()
    assert active_after.status_code == 200
    assert active_after.body["pid"] is None
    assert active_after.body["type"] is None
    assert active_after.body["expires_at"] is None
    assert len(launcher.processes) == 1
    assert launcher.processes[0].poll() is not None

    access_log = (
        Path(new_game_config["logging"]["dir"])
        / new_game_config["logging"]["access_file"]
    ).read_text(encoding="utf-8")
    assert "research_new_game started" in access_log
    assert "research_upd_game started" in access_log
    assert "research_upd_game finished" in access_log
    runs = db_reader.collect_runs()
    assert len(runs) == 1
    research_id = runs[0].research_id
    research_old = db_reader.research(research_id)
    assert research_old is not None
    assert research_old.ended_at is not None

    # Вторая часть: reset=true передаёт --reset и обнуляет сегодняшние ресерчи до сбора.
    emulator.clear()
    emulator.serve_empty_home()
    emulator.serve_listing(
        1,
        [pages.listing_card("reset-game", "Reset Game", today)],
    )
    emulator.serve_game_page("reset-game")
    second = api_steps.post_run({"reset": True})
    assert second.status_code == 200
    second_pid = second.body["pid"]
    assert len(launcher.commands) == 2
    assert "--reset" in launcher.commands[1]
    assert "--game-ids" not in launcher.commands[1]
    code2 = launcher.wait_process(second_pid, timeout=35.0)
    assert code2 == 0
    assert redis_admin.exists("research:run") is False
    assert redis_admin.page_entries() == []
    assert db_reader.research(research_id) is None
    runs_after = db_reader.collect_runs()
    assert len(runs_after) == 2
    new_research_id = runs_after[-1].research_id
    assert new_research_id != research_id
    new_research = db_reader.research(new_research_id)
    assert new_research is not None
    assert new_research.ended_at is not None
    days_slugs = {
        db_reader.game(game_id).slug
        for game_id in json.loads(new_research.day_game_ids)
    }
    assert days_slugs == {"reset-game"}
    access_log2 = (
        Path(new_game_config["logging"]["dir"])
        / new_game_config["logging"]["access_file"]
    ).read_text(encoding="utf-8")
    reset_idx = access_log2.rfind("reset_today_researches: deleted_today_researches=")
    second_start_idx = access_log2.rfind("research_new_game started")
    assert reset_idx != -1
    assert reset_idx < second_start_idx
