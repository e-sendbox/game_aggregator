from __future__ import annotations

import time
from pathlib import Path
from typing import Any, Callable

from tests.integration.new_game.clients.worker_runner import WorkerProcess, WorkerRunner


class WorkerSteps:
    def __init__(self, runner: WorkerRunner, config: dict[str, Any]) -> None:
        self.runner = runner
        self.config = config

    def start(
        self,
        *,
        run_type: str = "research",
        trigger: str = "принудительно",
        reset: bool = False,
        game_ids: list[int] | None = None,
        extra_args: list[str] | None = None,
        set_pid: bool = True,
        config: dict[str, Any] | None = None,
        registry: Any | None = None,
    ) -> WorkerProcess:
        return self.runner.start(
            run_type=run_type,
            trigger=trigger,
            reset=reset,
            game_ids=game_ids,
            extra_args=extra_args,
            set_pid=set_pid,
            config=config or self.config,
            registry=registry,
        )

    def wait(self, process: WorkerProcess, timeout: float = 15.0) -> int | None:
        return process.wait(timeout=timeout)

    def kill(self, process: WorkerProcess, timeout: float = 5.0) -> int | None:
        process.kill()
        return process.wait(timeout=timeout)

    def terminate(self, process: WorkerProcess, timeout: float = 5.0) -> int | None:
        process.terminate()
        return process.wait(timeout=timeout)

    def wait_until(self, predicate: Callable[[], bool], timeout: float = 5.0) -> bool:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if predicate():
                return True
            time.sleep(0.05)
        return False

    def error_log_path(self, config: dict[str, Any] | None = None) -> Path:
        cfg = config or self.config
        return Path(cfg["logging"]["dir"]) / cfg["logging"]["error_file"]

    def access_log_path(self, config: dict[str, Any] | None = None) -> Path:
        cfg = config or self.config
        return Path(cfg["logging"]["dir"]) / cfg["logging"]["access_file"]

    def read_error_log(self, config: dict[str, Any] | None = None) -> str:
        path = self.error_log_path(config)
        return path.read_text(encoding="utf-8") if path.exists() else ""

    def read_access_log(self, config: dict[str, Any] | None = None) -> str:
        path = self.access_log_path(config)
        return path.read_text(encoding="utf-8") if path.exists() else ""

    def wait_for_error_log(
        self,
        substring: str,
        *,
        timeout: float = 5.0,
        config: dict[str, Any] | None = None,
    ) -> str:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            text = self.read_error_log(config)
            if substring in text:
                return text
            time.sleep(0.05)
        return self.read_error_log(config)

    def wait_for_access_log(
        self,
        substring: str,
        *,
        timeout: float = 5.0,
        config: dict[str, Any] | None = None,
    ) -> str:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            text = self.read_access_log(config)
            if substring in text:
                return text
            time.sleep(0.05)
        return self.read_access_log(config)
