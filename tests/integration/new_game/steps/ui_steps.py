from __future__ import annotations

import json
import time
from typing import Any

from tests.integration.new_game.clients.ui_browser import UiBrowser


class UiSteps:
    def __init__(self, browser: UiBrowser) -> None:
        self.browser = browser
        self.page = browser.page

    def goto_main(self) -> None:
        self.browser.goto("/")
        self.page.wait_for_function(
            "() => !!document.getElementById('run-btn') && !!document.getElementById('lp-btn')"
        )

    def button_states(self) -> dict[str, dict[str, Any]]:
        return self.page.evaluate(
            """
            () => {
                const read = (id) => {
                    const el = document.getElementById(id);
                    return el ? {disabled: el.disabled, title: el.title || ''} : null;
                };
                return {run: read('run-btn'), lp: read('lp-btn')};
            }
            """
        )

    def call_refresh(self) -> None:
        self.page.evaluate("() => refreshRunLock()")

    def install_fetch_control(self) -> None:
        self.page.evaluate(
            """
            () => {
                window.__ngOrigFetch = window.fetch.bind(window);
                window.__ngActive = {manual: false, failNext: 0, calls: 0, pending: []};
                window.fetch = function (url, opts) {
                    if (!String(url).includes('/api/run/active')) {
                        return window.__ngOrigFetch(url, opts);
                    }
                    const state = window.__ngActive;
                    state.calls += 1;
                    if (state.manual) {
                        return new Promise((resolve) => state.pending.push(resolve));
                    }
                    if (state.failNext > 0) {
                        state.failNext -= 1;
                        return Promise.reject(new Error('temporary active check failure'));
                    }
                    return window.__ngOrigFetch(url, opts);
                };
            }
            """
        )

    def restore_fetch(self) -> None:
        self.page.evaluate(
            """
            () => {
                if (window.__ngOrigFetch) {
                    window.fetch = window.__ngOrigFetch;
                }
            }
            """
        )

    def set_manual_active(self, enabled: bool) -> None:
        self.page.evaluate("(v) => { window.__ngActive.manual = v; }", enabled)

    def fail_next_active_checks(self, count: int = 1) -> None:
        self.page.evaluate("(n) => { window.__ngActive.failNext = n; }", count)

    def active_calls(self) -> int:
        return int(self.page.evaluate("() => window.__ngActive ? window.__ngActive.calls : 0"))

    def pending_active_count(self) -> int:
        return int(
            self.page.evaluate(
                "() => window.__ngActive ? window.__ngActive.pending.length : 0"
            )
        )

    def resolve_pending_active(self, index: int, body: dict[str, Any]) -> None:
        self.page.evaluate(
            """
            ([idx, data]) => {
                const resolve = window.__ngActive.pending[idx];
                if (!resolve) throw new Error('no pending active request at ' + idx);
                resolve({ok: true, status: 200, json: () => Promise.resolve(data)});
            }
            """,
            [index, body],
        )

    def wait_for_active_calls(self, count: int, timeout_ms: int = 3000) -> None:
        self.page.wait_for_function(
            "(n) => window.__ngActive && window.__ngActive.calls >= n",
            arg=count,
            timeout=timeout_ms,
        )

    def wait_for_buttons(self, *, disabled: bool, timeout_ms: int = 3000) -> dict[str, dict[str, Any]]:
        self.page.wait_for_function(
            """
            (locked) => {
                const run = document.getElementById('run-btn');
                const lp = document.getElementById('lp-btn');
                if (!run || !lp) return false;
                return run.disabled === locked && lp.disabled === locked;
            }
            """,
            arg=disabled,
            timeout=timeout_ms,
        )
        return self.button_states()

    def install_active_sequence(self, responses: list[dict[str, Any]]) -> None:
        """Перехватывает /api/run/active: responses по одному на запрос (status/body/delay)."""
        state = {"index": 0}

        def handler(route: Any) -> None:
            index = state["index"]
            state["index"] += 1
            spec = responses[min(index, len(responses) - 1)]
            delay_ms = int(spec.get("delay_ms", 0))
            if delay_ms:
                time.sleep(delay_ms / 1000.0)
            status = int(spec.get("status", 200))
            body = spec.get("body")
            if isinstance(body, str):
                text = body
            else:
                text = json.dumps(body if body is not None else {})
            route.fulfill(status=status, content_type="application/json", body=text)

        self.page.route("**/api/run/active", handler)

    def uninstall_active_route(self) -> None:
        self.page.unroute("**/api/run/active")

    def count_active_requests(self) -> int:
        return len(getattr(self.page, "_new_game_active_requests", []))

    def route_active_once(self, handler: Any) -> None:
        self.page.route("**/api/run/active", handler)
