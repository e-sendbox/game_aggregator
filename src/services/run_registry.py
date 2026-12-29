from __future__ import annotations

import json
import time
from typing import Any, Callable

import redis

from src.clients.redis import RedisConfig

RUN_KEY = "research:run"
RUN_TTL_SECONDS = 30.0
RUN_INITIAL_TTL_SECONDS = 60.0
RUN_TYPES = ("research", "letsplay")


class RunRegistry:
    """Единая запись запуска ресерча в Redis под ключом research:run."""

    def __init__(
        self,
        config: RedisConfig,
        client: Any | None = None,
        *,
        key: str = RUN_KEY,
        initial_ttl_seconds: float | None = None,
        ttl_seconds: float = RUN_TTL_SECONDS,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self.config = config
        self.key = key
        self.initial_ttl_seconds = float(
            config.run_initial_ttl_seconds
            if initial_ttl_seconds is None
            else initial_ttl_seconds
        )
        self.ttl_seconds = float(ttl_seconds)
        self._initial_ttl_ex = max(1, int(round(self.initial_ttl_seconds)))
        self._ttl_ex = max(1, int(round(self.ttl_seconds)))
        self._clock = clock
        self._client = (
            client
            if client is not None
            else redis.Redis.from_url(
                config.url,
                decode_responses=True,
                socket_timeout=config.socket_timeout_seconds,
                socket_connect_timeout=config.socket_timeout_seconds,
            )
        )

    def _now(self, now: float | None = None) -> float:
        return float(self._clock() if now is None else now)

    @staticmethod
    def _encode(record: dict[str, Any]) -> str:
        return json.dumps(record, ensure_ascii=False, separators=(",", ":"))

    @staticmethod
    def _decode(raw: Any) -> dict[str, Any] | None:
        if raw is None:
            return None
        try:
            data = json.loads(raw)
        except (TypeError, ValueError):
            return None
        if not isinstance(data, dict):
            return None
        expires_at = data.get("expires_at")
        if not isinstance(expires_at, (int, float)) or isinstance(expires_at, bool):
            return None
        pid = data.get("pid")
        if pid is not None and (not isinstance(pid, int) or isinstance(pid, bool)):
            return None
        run_type = data.get("type")
        if run_type not in RUN_TYPES:
            return None
        return {
            "pid": pid,
            "type": run_type,
            "expires_at": float(expires_at),
        }

    def read(self) -> dict[str, Any] | None:
        """Читает текущую запись research:run без проверки срока действия."""
        return self._decode(self._client.get(self.key))

    def get_active(self, now: float | None = None) -> dict[str, Any] | None:
        """Возвращает запись, если ключ существует и expires_at больше текущего времени."""
        record = self.read()
        if record is None:
            return None
        if record["expires_at"] <= self._now(now):
            return None
        return record

    def claim(
        self,
        run_type: str,
        now: float | None = None,
    ) -> dict[str, Any] | None:
        """Атомарно занимает ключ через SET NX EX с стартовым TTL."""
        if run_type not in RUN_TYPES:
            raise ValueError(f"unknown run type: {run_type!r}")
        current = self._now(now)
        record = {
            "pid": None,
            "type": run_type,
            "expires_at": current + self.initial_ttl_seconds,
        }
        stored = self._client.set(
            self.key,
            self._encode(record),
            nx=True,
            ex=self._initial_ttl_ex,
        )
        return record if stored else None

    def set_pid(
        self,
        pid: int,
        run_type: str,
        now: float | None = None,
    ) -> dict[str, Any]:
        """Записывает PID воркера и обновляет expires_at и стартовый TTL."""
        if run_type not in RUN_TYPES:
            raise ValueError(f"unknown run type: {run_type!r}")
        current = self._now(now)
        record = {
            "pid": int(pid),
            "type": run_type,
            "expires_at": current + self.initial_ttl_seconds,
        }
        self._client.set(
            self.key,
            self._encode(record),
            ex=self._initial_ttl_ex,
        )
        return record

    def renew(
        self,
        pid: int,
        now: float | None = None,
        *,
        run_type: str | None = None,
    ) -> bool:
        """Атомарно продлевает только свою запись по pid/type на рабочий TTL."""
        if run_type is not None and run_type not in RUN_TYPES:
            raise ValueError(f"unknown run type: {run_type!r}")
        current = self._now(now)
        while True:
            with self._client.pipeline(transaction=True) as pipe:
                try:
                    pipe.watch(self.key)
                    record = self._decode(pipe.get(self.key))
                    if record is None or record.get("pid") != pid:
                        pipe.unwatch()
                        return False
                    if run_type is not None and record.get("type") != run_type:
                        pipe.unwatch()
                        return False
                    updated = {
                        "pid": pid,
                        "type": record["type"],
                        "expires_at": current + self.ttl_seconds,
                    }
                    pipe.multi()
                    pipe.set(
                        self.key,
                        self._encode(updated),
                        ex=self._ttl_ex,
                    )
                    pipe.execute()
                    return True
                except redis.WatchError:
                    continue

    def delete(
        self,
        pid: int | None,
        *,
        run_type: str | None = None,
    ) -> bool:
        """Атомарно удаляет запись только при совпадении pid/type."""
        if run_type is not None and run_type not in RUN_TYPES:
            raise ValueError(f"unknown run type: {run_type!r}")
        while True:
            with self._client.pipeline(transaction=True) as pipe:
                try:
                    pipe.watch(self.key)
                    record = self._decode(pipe.get(self.key))
                    if record is None or record.get("pid") != pid:
                        pipe.unwatch()
                        return False
                    if run_type is not None and record.get("type") != run_type:
                        pipe.unwatch()
                        return False
                    pipe.multi()
                    pipe.delete(self.key)
                    result = pipe.execute()
                    return bool(result and result[0])
                except redis.WatchError:
                    continue
