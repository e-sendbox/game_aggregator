from __future__ import annotations

import os
import subprocess
import sys
import threading
import time
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Callable

from tests.integration.new_game.data.config_factory import REPO_ROOT, save_config

WORKER_ENTRY = Path(__file__).resolve().parent / "worker_entry.py"


class WorkerProcess:
    def __init__(self, proc: subprocess.Popen[str]) -> None:
        self._proc = proc
        self.stdout: str = ""
        self.stderr: str = ""

    @property
    def pid(self) -> int:
        return int(self._proc.pid)

    @property
    def returncode(self) -> int | None:
        return self._proc.returncode

    def poll(self) -> int | None:
        return self._proc.poll()

    def is_running(self) -> bool:
        return self._proc.poll() is None

    def wait(self, timeout: float = 10.0) -> int | None:
        try:
            self._proc.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            return None
        try:
            out, err = self._proc.communicate(timeout=1.0)
            self.stdout += out or ""
            self.stderr += err or ""
        except Exception:
            pass
        return self._proc.returncode

    def terminate(self) -> None:
        try:
            self._proc.terminate()
        except Exception:
            pass

    def kill(self) -> None:
        try:
            self._proc.kill()
        except Exception:
            pass

    def wait_until_running(self, predicate: Callable[[], bool], timeout: float = 5.0) -> bool:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if predicate():
                return True
            time.sleep(0.05)
        return False


class WorkerRunner:
    """Запуск тестового воркера в отдельном процессе с реальными Redis/SQLite."""

    def __init__(self, config: dict[str, Any], registry: Any | None = None) -> None:
        self.config = config
        self.registry = registry
        self.processes: list[WorkerProcess] = []

    @property
    def config_path(self) -> str:
        return str(self.config["_config_path"])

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
        popen: Callable[..., subprocess.Popen] = subprocess.Popen,
    ) -> WorkerProcess:
        cfg = config or self.config
        if registry is not None:
            reg = registry
        elif self.registry is not None:
            reg = self.registry
        else:
            from src.clients.redis import RedisConfig
            from src.services.run_registry import RunRegistry

            reg = RunRegistry(RedisConfig.from_app_config(cfg))
        save_config(cfg)
        command = [
            sys.executable,
            str(WORKER_ENTRY),
            "--type",
            run_type,
            "--trigger",
            trigger,
            "--config",
            str(cfg["_config_path"]),
            "--startup-wait-seconds",
            "5",
        ]
        if reset:
            command.append("--reset")
        if run_type == "letsplay":
            command.extend(["--game-ids", _json_ids(game_ids or [])])
        if extra_args:
            command.extend(extra_args)
        proc = popen(
            command,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            cwd=str(REPO_ROOT),
            env={**os.environ, "CONFIG_PATH": str(cfg["_config_path"])},
        )
        process = WorkerProcess(proc)
        self.processes.append(process)
        if set_pid:
            reg.set_pid(process.pid, run_type)
        return process

    def cleanup(self) -> None:
        for process in list(self.processes):
            if process.is_running():
                process.terminate()
                if process.wait(timeout=1.0) is None:
                    process.kill()
                    process.wait(timeout=2.0)
            else:
                process.wait(timeout=0.5)
        self.processes.clear()


def _json_ids(ids: list[int]) -> str:
    import json

    return json.dumps(ids)


class FakeProcess:
    """Управляемый процесс для API-тестов: живой до terminate/kill или сразу завершённый."""

    def __init__(
        self,
        pid: int,
        *,
        returncode: int | None = None,
        wait_block: bool = True,
    ) -> None:
        self.pid = int(pid)
        self.returncode = returncode
        self.terminated = False
        self.killed = False
        self.wait_calls: list[float | None] = []
        self._release = threading.Event()
        if returncode is not None or not wait_block:
            self._release.set()

    def poll(self) -> int | None:
        if self._release.is_set():
            return self.returncode
        return None

    def wait(self, timeout: float | None = None) -> int:
        if not self._release.wait(timeout):
            return self.returncode  # type: ignore[return-value]
        return int(self.returncode if self.returncode is not None else 0)

    def terminate(self) -> None:
        self.terminated = True
        if self.returncode is None:
            self.returncode = -15
        self._release.set()

    def kill(self) -> None:
        self.killed = True
        if self.returncode is None:
            self.returncode = -9
        self._release.set()

    def finish(self, code: int = 0) -> None:
        self.returncode = code
        self._release.set()


class FakeProcessFactory:
    """Injectable Popen для T-053/T-054/T-060: запоминает команды, отдаёт FakeProcess."""

    def __init__(self, *, first_pid: int = 5000) -> None:
        self.commands: list[list[str]] = []
        self.processes: list[FakeProcess] = []
        self._next_pid = first_pid
        self._queued: list[FakeProcess | Exception] = []

    def queue(self, item: FakeProcess | Exception) -> None:
        self._queued.append(item)

    def queue_dead(self, returncode: int = 1) -> None:
        self.queue(FakeProcess(self._next_pid, returncode=returncode, wait_block=False))
        self._next_pid += 1

    def __call__(self, command: list[str], *args: Any, **kwargs: Any) -> FakeProcess:
        self.commands.append(list(command))
        if self._queued:
            item = self._queued.pop(0)
            if isinstance(item, Exception):
                raise item
            self.processes.append(item)
            return item
        proc = FakeProcess(self._next_pid)
        self._next_pid += 1
        self.processes.append(proc)
        return proc

    def cleanup(self) -> None:
        for proc in self.processes:
            proc.finish(0)


class HarnessPopenLauncher:
    """Popen-обёртка: выполняет команду веб-приложения через тестовый worker_entry."""

    def __init__(
        self,
        config_path: Path | str,
        *,
        extra_args: list[str] | None = None,
    ) -> None:
        self.config_path = Path(config_path)
        self.extra_args = list(extra_args or [])
        self.commands: list[list[str]] = []
        self.processes: list[subprocess.Popen[str]] = []
        self.launched: list[int] = []

    def __call__(self, command: list[str], *args: Any, **kwargs: Any) -> subprocess.Popen[str]:
        self.commands.append(list(command))
        if len(command) >= 5 and command[1:3] == ["-m", "research_worker"]:
            translated = [
                sys.executable,
                str(WORKER_ENTRY),
                *command[3:],
                "--config",
                str(self.config_path),
                "--startup-wait-seconds",
                "5",
                *self.extra_args,
            ]
        else:
            translated = list(command)
        proc = subprocess.Popen(
            translated,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            cwd=str(REPO_ROOT),
            env={**os.environ, "CONFIG_PATH": str(self.config_path)},
        )
        self.processes.append(proc)
        self.launched.append(proc.pid)
        return proc

    def wait_process(self, pid: int, timeout: float = 10.0) -> int | None:
        for proc in self.processes:
            if proc.pid == pid:
                try:
                    return proc.wait(timeout=timeout)
                except subprocess.TimeoutExpired:
                    return None
        return None

    def wait_all(self, timeout: float = 10.0) -> list[int | None]:
        results: list[int | None] = []
        for proc in list(self.processes):
            try:
                results.append(proc.wait(timeout=timeout))
            except subprocess.TimeoutExpired:
                results.append(None)
        return results

    def cleanup(self) -> None:
        for proc in list(self.processes):
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=2.0)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    try:
                        proc.wait(timeout=2.0)
                    except subprocess.TimeoutExpired:
                        pass


class SwitchablePopen:
    """Объект вместо модуля subprocess для web.app: Popen делегируется текущей фабрике."""

    def __init__(self) -> None:
        self.current: Callable[..., Any] = lambda *a, **k: (_ for _ in ()).throw(
            RuntimeError("Popen factory is not installed")
        )

    def set(self, factory: Callable[..., Any]) -> None:
        self.current = factory

    def Popen(self, *args: Any, **kwargs: Any) -> Any:  # noqa: N802
        return self.current(*args, **kwargs)


def make_subprocess_stub(factory: Callable[..., Any]) -> SimpleNamespace:
    return SimpleNamespace(Popen=factory)
