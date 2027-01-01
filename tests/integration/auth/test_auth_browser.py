from __future__ import annotations

import pytest
from qase.pytest import qase

pytestmark = [pytest.mark.integration, pytest.mark.auth]


@qase.id(246)
def test_t027_browser_without_credentials_gets_401(ui_steps_factory):
    steps = ui_steps_factory(with_credentials=False)
    assert steps.open_root() == 401


@qase.id(247)
def test_t028_browser_with_credentials_opens_page(ui_steps_factory):
    steps = ui_steps_factory(with_credentials=True)
    assert steps.open_root() == 200
    assert steps.wait_page_ready()


@qase.id(248)
def test_t029_browser_api_fetch_sends_csrf_token(ui_steps_factory):
    steps = ui_steps_factory(with_credentials=True)
    assert steps.open_root() == 200
    result = steps.post_via_api_fetch("/api/auth/csrf")
    assert result["status"] == 405
    assert result["status"] != 403
    assert result["meta_token"]
    assert result["sent_token"] == result["meta_token"]


@qase.id(249)
def test_t030_browser_event_source_works_with_basic_auth(ui_steps_factory):
    steps = ui_steps_factory(with_credentials=True)
    assert steps.open_root() == 200
    result = steps.event_source_status("/api/activity/stream")
    assert result["status"] == 200
    assert "text/event-stream" in result["content_type"]
