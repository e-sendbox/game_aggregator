from __future__ import annotations

import threading
from datetime import datetime, timezone
from pathlib import Path

import pytest
from qase.pytest import qase

from tests.integration.new_game.data import pages
from tests.integration.new_game.steps.collect_steps import RecordingWorker


pytestmark = [pytest.mark.integration, pytest.mark.new_game]


def _today():
    return datetime.now(timezone.utc).date()


@qase.id(196)
def test_t037_redis_unavailable_at_api_start_returns_500_without_worker(
    api_client,
    api_steps,
    emulator,
    redis_service,
    redis_admin,
):
    today = _today()
    emulator.serve_empty_home()
    emulator.serve_listing(1, [pages.listing_card("never", "Never", today)])
    factory = api_client.use_fake_popen()

    redis_service.stop()
    try:
        response = api_steps.post_run({})
        error_log = (
            Path(api_client.config["logging"]["dir"])
            / api_client.config["logging"]["error_file"]
        ).read_text(encoding="utf-8")
    finally:
        redis_service.start()

    assert response.status_code == 500
    assert response.body == {}
    assert "api/run start failed" in error_log
    assert factory.commands == []
    assert factory.processes == []
    assert emulator.requests() == []
    assert redis_admin.keys() == []
    assert redis_admin.stream_entries("research:collect") == []


@qase.id(197)
def test_t038_redis_stops_after_carousel_keeps_early_page_and_raises(
    site_researcher,
    emulator,
    emulator_gate,
    redis_steps,
    redis_service,
    collect_steps,
):
    today = _today()
    site_researcher.config["research"]["max_pages"] = 1
    gate = emulator_gate()
    emulator.serve_empty_home()
    emulator.serve_listing(
        1,
        [pages.listing_card("after-carousel", "After Carousel", today)],
        gate=gate,
    )
    recording_worker = RecordingWorker(site_researcher.collect_worker)
    site_researcher.collect_worker = recording_worker

    outcome: list = []

    def run_pipeline() -> None:
        outcome.append(collect_steps.call_research_new_game(site_researcher))

    thread = threading.Thread(target=run_pipeline, daemon=True)
    thread.start()
    assert gate.arrived.wait(timeout=8.0)
    assert len(redis_steps.page_by_source("carousel", 0)) == 1

    redis_service.stop()
    try:
        gate.open()
        thread.join(timeout=15.0)
        assert not thread.is_alive()
    finally:
        redis_service.start()

    assert len(outcome) == 1
    result = outcome[0]
    assert result.error is not None
    assert recording_worker.calls == []
    failed = [
        kwargs
        for event_type, kwargs in site_researcher.rl.events
        if event_type == "run.failed"
    ]
    assert len(failed) == 1
    assert failed[0]["status"] == "failed"

    records_all = redis_steps.page_records()
    assert [(r.source, r.page) for r in records_all] == [("carousel", 0)]
    assert records_all[0].error is None
    assert redis_steps.forbidden_keys(site_researcher.rl.run_id) == []
    assert redis_steps.markers() == []
