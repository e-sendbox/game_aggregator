from __future__ import annotations

from typing import Any

from fastapi.testclient import TestClient

from tests.integration.new_game.data.config_factory import (
    TEST_AUTH_PASSWORD,
    TEST_AUTH_USERNAME,
    save_config,
)
from web.auth import build_basic_auth_header


class ApiTestClient:
    """HTTP-клиент к FastAPI-приложению с изолированными Redis/DB/конфигом."""

    def __init__(
        self,
        app_module: Any,
        config: dict[str, Any],
        *,
        registry: Any = None,
        web_context: Any = None,
        popen_switch: Any = None,
        username: str = TEST_AUTH_USERNAME,
        password: str = TEST_AUTH_PASSWORD,
    ) -> None:
        self.app_module = app_module
        self.config = config
        self.registry = registry
        self.web_context = web_context
        self.popen_switch = popen_switch
        self._cleanup_callbacks: list[Any] = []
        self._csrf_token_cache: str | None = None
        self._client = TestClient(app_module.app, raise_server_exceptions=False)
        self._client.headers["Authorization"] = build_basic_auth_header(username, password)

    def use_fake_popen(self) -> Any:
        from tests.integration.new_game.clients.worker_runner import FakeProcessFactory

        factory = FakeProcessFactory()
        self._cleanup_callbacks.append(factory.cleanup)
        if self.popen_switch is not None:
            self.popen_switch.set(factory)
        return factory

    def use_harness_popen(self, extra_args: list[str] | None = None) -> Any:
        from tests.integration.new_game.clients.worker_runner import HarnessPopenLauncher

        launcher = HarnessPopenLauncher(
            self.config["_config_path"],
            extra_args=extra_args,
        )
        self._cleanup_callbacks.append(launcher.cleanup)
        if self.popen_switch is not None:
            self.popen_switch.set(launcher)
        return launcher

    def set_popen(self, factory: Any) -> Any:
        if self.popen_switch is not None:
            self.popen_switch.set(factory)
        return factory

    def _sync(self) -> None:
        save_config(self.config)

    def _csrf_token(self) -> str:
        if self._csrf_token_cache is None:
            response = self._client.get("/api/auth/csrf")
            response.raise_for_status()
            self._csrf_token_cache = response.json()["csrf_token"]
        return self._csrf_token_cache

    def _csrf_headers(self, headers: dict[str, str] | None = None) -> dict[str, str]:
        merged = dict(headers or {})
        merged["X-CSRF-Token"] = self._csrf_token()
        return merged

    def post_run(self, payload: dict[str, Any] | None = None) -> Any:
        self._sync()
        headers = self._csrf_headers()
        if payload is None:
            return self._client.post("/api/run", headers=headers)
        return self._client.post("/api/run", json=payload, headers=headers)

    def get_active(self) -> Any:
        self._sync()
        return self._client.get("/api/run/active")

    def get(self, path: str, **kwargs: Any) -> Any:
        self._sync()
        return self._client.get(path, **kwargs)

    def post(self, path: str, **kwargs: Any) -> Any:
        self._sync()
        kwargs["headers"] = self._csrf_headers(kwargs.get("headers"))
        return self._client.post(path, **kwargs)

    def run_scheduled(self) -> None:
        self._sync()
        self.app_module._scheduled_run()

    def start_worker_via_web(
        self,
        run_type: str = "research",
        *,
        reset: bool = False,
        trigger: str = "принудительно",
        game_ids: list[int] | None = None,
    ) -> tuple[bool, dict[str, Any] | None]:
        self._sync()
        return self.app_module._start_worker(
            run_type,
            trigger,
            reset=reset,
            game_ids=game_ids,
        )

    def close(self) -> None:
        for callback in reversed(self._cleanup_callbacks):
            try:
                callback()
            except Exception:
                pass
        self._cleanup_callbacks.clear()
        try:
            self._client.close()
        except Exception:
            pass
