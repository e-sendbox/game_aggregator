from __future__ import annotations

import socket
import threading
import time
from typing import Any

import uvicorn


def _free_port(host: str = "127.0.0.1") -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind((host, 0))
        return int(sock.getsockname()[1])


class EphemeralAuthServer:
    """Короткоживущий uvicorn-сервер для браузерных тестов авторизации."""

    def __init__(self, app: Any, *, host: str = "127.0.0.1", port: int | None = None) -> None:
        self._app = app
        self._host = host
        self._port = port or _free_port(host)
        self._server: uvicorn.Server | None = None
        self._thread: threading.Thread | None = None

    @property
    def url(self) -> str:
        return f"http://{self._host}:{self._port}"

    def start(self, timeout: float = 8.0) -> None:
        if self._server is not None:
            return
        config = uvicorn.Config(
            self._app,
            host=self._host,
            port=self._port,
            log_level="warning",
            access_log=False,
            lifespan="off",
        )
        server = uvicorn.Server(config)
        server.install_signal_handlers = lambda: None  # type: ignore[method-assign]
        thread = threading.Thread(target=server.run, daemon=True)
        self._server = server
        self._thread = thread
        thread.start()
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            try:
                with socket.create_connection((self._host, self._port), timeout=0.2):
                    return
            except OSError:
                time.sleep(0.05)
        raise RuntimeError(f"auth test server did not start at {self.url}")

    def stop(self) -> None:
        server = self._server
        thread = self._thread
        self._server = None
        self._thread = None
        if server is not None:
            server.should_exit = True
        if thread is not None and thread is not threading.current_thread():
            thread.join(timeout=5.0)


class AuthBrowser:
    """Playwright-браузер для проверок Basic Auth и браузерных запросов."""

    def __init__(
        self,
        base_url: str,
        *,
        http_credentials: dict[str, str] | None = None,
        headless: bool = True,
    ) -> None:
        self.base_url = base_url
        self.http_credentials = http_credentials
        self.headless = headless
        self._playwright: Any = None
        self._browser: Any = None
        self._context: Any = None
        self.page: Any = None

    def start(self) -> "AuthBrowser":
        from playwright.sync_api import sync_playwright

        self._playwright = sync_playwright().start()
        self._browser = self._playwright.chromium.launch(headless=self.headless)
        context_kwargs: dict[str, Any] = {}
        if self.http_credentials:
            context_kwargs["http_credentials"] = self.http_credentials
        self._context = self._browser.new_context(**context_kwargs)
        self.page = self._context.new_page()
        return self

    def goto(self, path: str = "/") -> Any:
        return self.page.goto(
            f"{self.base_url}{path}",
            wait_until="domcontentloaded",
            timeout=10000,
        )

    def close(self) -> None:
        for obj in (self._context, self._browser):
            if obj is not None:
                try:
                    obj.close()
                except Exception:
                    pass
        if self._playwright is not None:
            try:
                self._playwright.stop()
            except Exception:
                pass
        self.page = None
        self._context = None
        self._browser = None
        self._playwright = None
