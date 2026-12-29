from __future__ import annotations

from typing import Any

from fastapi.testclient import TestClient

from tests.integration.new_game.data.config_factory import save_config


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
    ) -> None:
        self.app_module = app_module
        self.config = config
        self.registry = registry
        self.web_context = web_context
        self.popen_switch = popen_switch
        self._cleanup_callbacks: list[Any] = []
        self._client = TestClient(app_module.app, raise_server_exceptions=False)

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

    def post_run(self, payload: dict[str, Any] | None = None) -> Any:
        self._sync()
        if payload is None:
            return self._client.post("/api/run")
        return self._client.post("/api/run", json=payload)

    def get_active(self) -> Any:
        self._sync()
        return self._client.get("/api/run/active")

    def get(self, path: str, **kwargs: Any) -> Any:
        self._sync()
        return self._client.get(path, **kwargs)

    def post(self, path: str, **kwargs: Any) -> Any:
        self._sync()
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
