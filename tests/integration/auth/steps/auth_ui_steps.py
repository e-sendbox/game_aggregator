from __future__ import annotations

from typing import Any

from tests.integration.auth.clients.auth_ui_browser import AuthBrowser
from tests.integration.auth.data.auth_routes import SSE_ROUTE


class AuthUiSteps:
    def __init__(self, browser: AuthBrowser) -> None:
        self.browser = browser
        self.page = browser.page

    def open_root(self) -> int:
        response = self.browser.goto("/")
        if response is None:
            raise AssertionError("страница не вернула HTTP-ответ")
        return int(response.status)

    def wait_page_ready(self) -> bool:
        self.page.wait_for_function(
            "() => !!document.getElementById('run-btn') && !!document.getElementById('lp-btn')"
        )
        return True

    def post_via_api_fetch(self, path: str = "/api/auth/csrf") -> dict[str, Any]:
        meta_token = self.page.evaluate(
            "() => (document.querySelector('meta[name=\"csrf-token\"]') || {}).content || ''"
        )
        with self.page.expect_request(
            lambda request: request.method == "POST" and path in request.url
        ) as request_info:
            status = self.page.evaluate(
                "(path) => apiFetch(path, {method: 'POST'}).then((r) => r.status)",
                path,
            )
        request = request_info.value
        return {
            "status": int(status),
            "meta_token": meta_token,
            "sent_token": request.headers.get("x-csrf-token", ""),
        }

    def event_source_status(self, path: str = SSE_ROUTE) -> dict[str, Any]:
        with self.page.expect_response(
            lambda response: path in response.url and response.request.method == "GET"
        ) as response_info:
            self.page.evaluate(
                """(path) => {
                    if (window.__authEventSource) window.__authEventSource.close();
                    window.__authEventSource = new EventSource(path);
                }""",
                path,
            )
        response = response_info.value
        content_type = response.headers.get("content-type", "")
        self.page.evaluate(
            """() => {
                if (window.__authEventSource) {
                    window.__authEventSource.close();
                    window.__authEventSource = null;
                }
            }"""
        )
        return {"status": int(response.status), "content_type": content_type}
