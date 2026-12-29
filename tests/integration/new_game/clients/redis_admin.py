from __future__ import annotations

import json
import subprocess
import time
from pathlib import Path
from typing import Any, Callable
from urllib.parse import urlsplit

import redis

from tests.integration.new_game.data.config_factory import REPO_ROOT


class RedisAdmin:
    """Обёртка над реальным Redis: очистка, чтение stream/ключей, ожидания."""

    def __init__(
        self,
        url: str,
        *,
        socket_timeout: float = 1.5,
    ) -> None:
        self.url = url
        self._client = redis.Redis.from_url(
            url,
            decode_responses=True,
            socket_timeout=socket_timeout,
            socket_connect_timeout=socket_timeout,
        )

    def raw_client(self) -> redis.Redis:
        return self._client

    def ping(self) -> bool:
        return bool(self._client.ping())

    def flush(self) -> None:
        self._client.flushdb()

    def keys(self, pattern: str = "*") -> list[str]:
        return sorted(str(k) for k in self._client.keys(pattern))

    def exists(self, key: str) -> bool:
        return bool(self._client.exists(key))

    def get(self, key: str) -> str | None:
        return self._client.get(key)

    def set(self, key: str, value: str, *, ex: float | int | None = None) -> bool:
        return bool(self._client.set(key, value, ex=ex))

    def delete(self, *keys: str) -> int:
        if not keys:
            return 0
        return int(self._client.delete(*keys))

    def ttl(self, key: str) -> int:
        return int(self._client.ttl(key))

    def pttl(self, key: str) -> int:
        return int(self._client.pttl(key))

    def type(self, key: str) -> str:
        return str(self._client.type(key))

    def hgetall(self, key: str) -> dict[str, str]:
        return dict(self._client.hgetall(key) or {})

    def stream_entries(self, stream: str = "research:collect") -> list[tuple[str, dict[str, str]]]:
        rows = self._client.xrange(stream, min="-", max="+") or []
        result: list[tuple[str, dict[str, str]]] = []
        for entry_id, fields in rows:
            result.append((str(entry_id), dict(fields or {})))
        return result

    def page_entries(self, stream: str = "research:collect") -> list[dict[str, str]]:
        pages: list[dict[str, str]] = []
        for _entry_id, fields in self.stream_entries(stream):
            if str(fields.get("kind") or "") == "page":
                pages.append(fields)
        return pages

    def all_entries(self, stream: str = "research:collect") -> list[dict[str, str]]:
        return [fields for _entry_id, fields in self.stream_entries(stream)]

    def wait_until(
        self,
        predicate: Callable[[], Any],
        *,
        timeout: float = 5.0,
        interval: float = 0.05,
        message: str = "condition",
    ) -> Any:
        deadline = time.monotonic() + timeout
        last: Any = None
        while True:
            last = predicate()
            if last:
                return last
            if time.monotonic() >= deadline:
                raise AssertionError(f"timeout waiting for {message}")
            time.sleep(interval)

    def wait_for_pages(
        self,
        count: int,
        *,
        stream: str = "research:collect",
        timeout: float = 5.0,
    ) -> list[dict[str, str]]:
        self.wait_until(
            lambda: len(self.page_entries(stream)) >= count,
            timeout=timeout,
            message=f"{count} page entries in {stream}",
        )
        return self.page_entries(stream)

    def wait_for_key(self, key: str, *, timeout: float = 5.0) -> bool:
        self.wait_until(lambda: self.exists(key), timeout=timeout, message=f"key {key}")
        return True

    def wait_for_key_absent(self, key: str, *, timeout: float = 5.0) -> bool:
        self.wait_until(lambda: not self.exists(key), timeout=timeout, message=f"key {key} absent")
        return True

    def wait_for_stream_empty(self, *, stream: str = "research:collect", timeout: float = 5.0) -> bool:
        self.wait_until(
            lambda: len(self.stream_entries(stream)) == 0,
            timeout=timeout,
            message=f"empty stream {stream}",
        )
        return True

    @staticmethod
    def decode_json(raw: str | None, *, default: Any = None) -> Any:
        try:
            return json.loads(raw or "")
        except Exception:
            return default


class RedisTestService:
    """Управление реальным контейнером redis-test через docker compose."""

    def __init__(
        self,
        url: str,
        *,
        project_root: Path | str = REPO_ROOT,
        compose_files: tuple[str, ...] = ("docker-compose.yml", "docker-compose.test.yml"),
    ) -> None:
        self.url = url
        parsed = urlsplit(url)
        self.host = parsed.hostname or "127.0.0.1"
        self.port = int(parsed.port or 6379)
        self.project_root = Path(project_root)
        self.compose_files = compose_files
        self._docker_available: bool | None = None

    def _compose(self, *args: str, timeout: float = 30.0) -> subprocess.CompletedProcess[str]:
        command = ["docker", "compose"]
        for path in self.compose_files:
            command.extend(["-f", path])
        command.extend(args)
        return subprocess.run(
            command,
            cwd=str(self.project_root),
            capture_output=True,
            text=True,
            timeout=timeout,
        )

    def _ping(self, timeout: float = 0.5) -> bool:
        client = redis.Redis.from_url(
            self.url,
            socket_timeout=timeout,
            socket_connect_timeout=timeout,
        )
        try:
            return bool(client.ping())
        except Exception:
            return False
        finally:
            try:
                client.close()
            except Exception:
                pass

    def is_available(self, timeout: float = 0.5) -> bool:
        return self._ping(timeout)

    def wait_available(self, timeout: float = 15.0) -> bool:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if self._ping(0.5):
                return True
            time.sleep(0.1)
        return self._ping(0.2)

    def wait_unavailable(self, timeout: float = 10.0) -> bool:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if not self._ping(0.3):
                return True
            time.sleep(0.1)
        return not self._ping(0.2)

    def ensure_running(self) -> None:
        if self._ping(0.5):
            return
        result = self._compose("up", "-d", "redis-test")
        if result.returncode != 0:
            raise RuntimeError(
                f"failed to start redis-test: {result.stderr.strip() or result.stdout.strip()}"
            )
        if not self.wait_available(20.0):
            raise RuntimeError("redis-test did not become available")

    def start(self) -> None:
        result = self._compose("start", "redis-test")
        if result.returncode != 0:
            result = self._compose("up", "-d", "redis-test")
        if result.returncode != 0:
            raise RuntimeError(
                f"failed to start redis-test: {result.stderr.strip() or result.stdout.strip()}"
            )
        if not self.wait_available(20.0):
            raise RuntimeError("redis-test did not become available")

    def stop(self) -> None:
        result = self._compose("stop", "redis-test")
        if result.returncode != 0:
            raise RuntimeError(
                f"failed to stop redis-test: {result.stderr.strip() or result.stdout.strip()}"
            )
        if not self.wait_unavailable(15.0):
            raise RuntimeError("redis-test did not stop")
