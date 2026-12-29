from __future__ import annotations

import argparse
import os
import sys
import time
from pathlib import Path
from typing import Any, Callable

REPO_ROOT = Path(__file__).resolve().parents[4]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

import yaml  # noqa: E402

import research_worker  # noqa: E402
from src.clients.redis import RedisConfig  # noqa: E402
from src.processors.site_researcher import SiteResearcher  # noqa: E402
from src.services.run_registry import RunRegistry  # noqa: E402
from tests.integration.new_game.clients.external_stubs import (  # noqa: E402
    apply_stubs_to_site,
    make_stubs,
)


class FaultyHeartbeatRegistry:
    """Обёртка RunRegistry для инъекции падения heartbeat-потока в T-057."""

    def __init__(self, base: RunRegistry, *, fail_after_renews: int | None = None) -> None:
        self._base = base
        self._fail_after_renews = fail_after_renews
        self.renew_calls = 0

    @property
    def key(self) -> str:
        return self._base.key

    @property
    def initial_ttl_seconds(self) -> float:
        return self._base.initial_ttl_seconds

    @property
    def ttl_seconds(self) -> float:
        return self._base.ttl_seconds

    def read(self) -> dict[str, Any] | None:
        return self._base.read()

    def get_active(self, now: float | None = None) -> dict[str, Any] | None:
        return self._base.get_active(now)

    def renew(self, pid: int, now: float | None = None, *, run_type: str | None = None) -> bool:
        if self._fail_after_renews is not None and self.renew_calls >= self._fail_after_renews:
            raise RuntimeError("injected heartbeat failure")
        result = self._base.renew(pid, now, run_type=run_type)
        self.renew_calls += 1
        return result

    def delete(self, pid: int | None, *, run_type: str | None = None) -> bool:
        return self._base.delete(pid, run_type=run_type)


def _wait_for_lock(registry: RunRegistry, pid: int, timeout: float) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            record = registry.read()
        except Exception:
            record = None
        if record is not None and record.get("pid") == pid:
            return
        time.sleep(0.02)
    raise RuntimeError(
        f"research:run lock for pid={pid} was not registered within {timeout}s"
    )


def _load_config(path: str) -> dict[str, Any]:
    with open(path, encoding="utf-8") as fh:
        return yaml.safe_load(fh)


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Test worker harness")
    parser.add_argument("--type", dest="run_type", required=True, choices=("research", "letsplay"))
    parser.add_argument("--trigger", default="принудительно")
    parser.add_argument("--reset", action="store_true")
    parser.add_argument("--game-ids", dest="game_ids", default=None)
    parser.add_argument("--config", default=os.environ.get("CONFIG_PATH", "config.yaml"))
    parser.add_argument("--initial-ttl", type=float, default=None)
    parser.add_argument("--ttl", type=float, default=None)
    parser.add_argument("--heartbeat-interval", type=float, default=None)
    parser.add_argument("--heartbeat-retry-interval", type=float, default=None)
    parser.add_argument("--startup-wait-seconds", type=float, default=5.0)
    parser.add_argument("--heartbeat-fail-after", type=int, default=None)
    parser.add_argument("--no-stub-external", action="store_true")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    config = _load_config(args.config)
    redis_config = RedisConfig.from_app_config(config)

    base_registry = RunRegistry(
        redis_config,
        initial_ttl_seconds=args.initial_ttl,
        ttl_seconds=args.ttl if args.ttl is not None else 30.0,
    )
    registry: Any = base_registry
    if args.heartbeat_fail_after is not None:
        registry = FaultyHeartbeatRegistry(
            base_registry,
            fail_after_renews=args.heartbeat_fail_after,
        )

    pid = os.getpid()
    try:
        _wait_for_lock(base_registry, pid, args.startup_wait_seconds)
    except Exception as exc:
        print(f"worker_entry: {exc}", file=sys.stderr)
        return 1

    stubs: dict[str, Any] | None = None
    if not args.no_stub_external:
        stubs = make_stubs()

    def site_factory(cfg: dict[str, Any]) -> Any:
        site = SiteResearcher(cfg)
        if stubs is not None:
            apply_stubs_to_site(site, stubs)
        return site

    worker_argv = [
        "--type",
        args.run_type,
        "--trigger",
        args.trigger,
    ]
    if args.reset:
        worker_argv.append("--reset")
    if args.run_type == "letsplay":
        worker_argv.extend(["--game-ids", args.game_ids or "[]"])

    heartbeat_interval = (
        args.heartbeat_interval
        if args.heartbeat_interval is not None
        else research_worker.HEARTBEAT_INTERVAL_SECONDS
    )
    heartbeat_retry_interval = (
        args.heartbeat_retry_interval
        if args.heartbeat_retry_interval is not None
        else research_worker.HEARTBEAT_RETRY_SECONDS
    )
    return research_worker.run_worker(
        worker_argv,
        config=config,
        registry=registry,
        site_factory=site_factory,
        heartbeat_interval=heartbeat_interval,
        heartbeat_retry_interval=heartbeat_retry_interval,
    )


if __name__ == "__main__":
    raise SystemExit(main())
