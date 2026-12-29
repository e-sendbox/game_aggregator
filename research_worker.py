from __future__ import annotations

import argparse
import json
import os
import sys
import threading
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable

import redis
import yaml

from src.clients.redis import RedisConfig
from src.processors.site_researcher import SiteResearcher
from src.services.run_registry import RunRegistry

CONFIG_PATH = os.environ.get("CONFIG_PATH", "config.yaml")
HEARTBEAT_INTERVAL_SECONDS = 15.0
HEARTBEAT_RETRY_SECONDS = 5.0


class RunLockLostError(RuntimeError):
    """Блокировка research:run потеряна во время работы воркера."""


def _load_config() -> dict:
    with open(CONFIG_PATH, encoding="utf-8") as fh:
        return yaml.safe_load(fh)


def _write_error_file(config: dict | None, message: str) -> None:
    logging = (config or {}).get("logging") or {}
    log_dir = logging.get("dir", "logs")
    error_file = logging.get("error_file", "error.log")
    path = Path(log_dir) / error_file
    path.parent.mkdir(parents=True, exist_ok=True)
    ts = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    with path.open("a", encoding="utf-8") as fh:
        fh.write(f"{ts} ERROR {message}\n")


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Одноразовый процесс ресерча")
    parser.add_argument("--type", dest="run_type", required=True, choices=("research", "letsplay"))
    parser.add_argument("--trigger", default="принудительно")
    parser.add_argument("--reset", action="store_true")
    parser.add_argument("--game-ids", dest="game_ids", default=None)
    return parser


def _parse_game_ids(raw: str | None) -> list[int]:
    if raw is None:
        raise ValueError("для type=letsplay обязателен --game-ids")
    try:
        data = json.loads(raw)
    except ValueError as exc:
        raise ValueError(f"--game-ids должен быть JSON-массивом: {exc}") from exc
    if not isinstance(data, list) or not data:
        raise ValueError("--game-ids должен быть непустым JSON-массивом")
    game_ids: list[int] = []
    for value in data:
        if not isinstance(value, int) or isinstance(value, bool) or value <= 0:
            raise ValueError("--game-ids должен содержать целые положительные ID")
        if value not in game_ids:
            game_ids.append(value)
    return game_ids


def _build_heartbeat_fatal_handler(
    config: dict | None,
) -> Callable[[BaseException], None]:
    def handler(exc: BaseException) -> None:
        message = f"research_worker heartbeat failed: {type(exc).__name__}: {exc}"
        try:
            _write_error_file(config, message)
        except Exception:
            pass
        os._exit(1)

    return handler


def _heartbeat_loop(
    registry: RunRegistry,
    pid: int,
    stop_event: threading.Event,
    interval: float,
    main_alive: Callable[[], bool],
    lost_event: threading.Event | None = None,
    *,
    run_type: str | None = None,
    retry_interval: float = HEARTBEAT_RETRY_SECONDS,
    first_attempt_done: threading.Event | None = None,
    fatal_handler: Callable[[BaseException], None] | None = None,
) -> None:
    lost = lost_event if lost_event is not None else threading.Event()
    wait_seconds = 0.0
    first_attempt = True

    def mark_first_attempt() -> None:
        nonlocal first_attempt
        if first_attempt:
            first_attempt = False
            if first_attempt_done is not None:
                first_attempt_done.set()

    unexpected: BaseException | None = None
    exited_for: str | None = None
    try:
        while not stop_event.wait(wait_seconds):
            if not main_alive():
                exited_for = "main_dead"
                break
            try:
                renewed = registry.renew(pid, run_type=run_type)
            except (redis.RedisError, OSError):
                mark_first_attempt()
                wait_seconds = retry_interval
                continue
            if not renewed:
                lost.set()
                exited_for = "lost"
                break
            mark_first_attempt()
            wait_seconds = interval
        else:
            exited_for = "stop"
    except BaseException as exc:
        unexpected = exc
    finally:
        mark_first_attempt()
        if unexpected is None and exited_for is None:
            unexpected = RuntimeError("heartbeat loop exited unexpectedly")
        if (
            unexpected is None
            and exited_for != "main_dead"
            and exited_for != "lost"
            and not stop_event.is_set()
            and not lost.is_set()
            and main_alive()
        ):
            unexpected = RuntimeError("heartbeat thread stopped unexpectedly")
        if unexpected is not None and not stop_event.is_set():
            lost.set()
            if fatal_handler is not None:
                fatal_handler(unexpected)
            else:
                raise unexpected


def _start_heartbeat(
    registry: RunRegistry,
    pid: int,
    *,
    interval: float,
    main_alive: Callable[[], bool] | None = None,
    run_type: str | None = None,
    retry_interval: float = HEARTBEAT_RETRY_SECONDS,
    fatal_handler: Callable[[BaseException], None] | None = None,
) -> tuple[threading.Event, threading.Event, threading.Thread]:
    stop_event = threading.Event()
    lost_event = threading.Event()
    first_attempt_done = threading.Event()
    check_alive = main_alive or threading.main_thread().is_alive
    thread = threading.Thread(
        target=_heartbeat_loop,
        args=(registry, pid, stop_event, interval, check_alive, lost_event),
        kwargs={
            "run_type": run_type,
            "retry_interval": retry_interval,
            "first_attempt_done": first_attempt_done,
            "fatal_handler": fatal_handler,
        },
        daemon=True,
        name="research-worker-heartbeat",
    )
    thread.start()
    first_attempt_done.wait(timeout=10.0)
    return stop_event, lost_event, thread


def run_worker(
    argv: list[str] | None = None,
    *,
    config: dict | None = None,
    registry: RunRegistry | None = None,
    site_factory: Callable[[dict], Any] = SiteResearcher,
    heartbeat_interval: float = HEARTBEAT_INTERVAL_SECONDS,
    heartbeat_retry_interval: float = HEARTBEAT_RETRY_SECONDS,
) -> int:
    args = _build_parser().parse_args(argv)

    game_ids: list[int] | None = None
    if args.run_type == "letsplay":
        try:
            game_ids = _parse_game_ids(args.game_ids)
        except ValueError as exc:
            print(f"research_worker: {exc}", file=sys.stderr)
            return 1

    if config is None:
        config = _load_config()
    if registry is None:
        registry = RunRegistry(RedisConfig.from_app_config(config))

    pid = os.getpid()
    stop_event, lost_event, heartbeat_thread = _start_heartbeat(
        registry,
        pid,
        interval=heartbeat_interval,
        run_type=args.run_type,
        retry_interval=heartbeat_retry_interval,
        fatal_handler=_build_heartbeat_fatal_handler(config),
    )

    def check_lock() -> None:
        if lost_event.is_set():
            raise RunLockLostError("потеряна блокировка research:run")

    site: Any | None = None
    exit_code = 0
    try:
        check_lock()
        site = site_factory(config)
        check_lock()
        if args.run_type == "research":
            site.rl.emit_event(
                "run.requested",
                stage="web",
                message="Запрошен запуск ресерча",
                data={
                    "type": "research",
                    "trigger": args.trigger,
                    "reset": bool(args.reset),
                },
            )
            if args.reset:
                check_lock()
                site.reset_today_researches()
            check_lock()
            site.research_new_game(args.trigger)
            check_lock()
            site.research_upd_game(args.trigger)
            check_lock()
        else:
            site.rl.emit_event(
                "run.requested",
                stage="web",
                message=f"Запрошен поиск летсплеев для {len(game_ids or [])} игр",
                data={
                    "type": "letsplay",
                    "trigger": args.trigger,
                    "game_count": len(game_ids or []),
                },
            )
            check_lock()
            site.research_letsplay(game_ids, args.trigger)
            check_lock()
    except Exception as exc:
        exit_code = 1
        message = f"research_worker failed: {type(exc).__name__}: {exc}"
        print(f"research_worker: {message}", file=sys.stderr)
        try:
            if site is not None and hasattr(site, "rl"):
                site.rl.error(message)
            else:
                _write_error_file(config, message)
        except Exception:
            try:
                _write_error_file(config, message)
            except Exception:
                pass
    finally:
        stop_event.set()
        heartbeat_thread.join(timeout=2.0)
        try:
            registry.delete(pid, run_type=args.run_type)
        except Exception as exc:
            try:
                _write_error_file(config, f"research_worker cleanup failed: {exc}")
            except Exception:
                pass
        if site is not None and hasattr(site, "rl") and hasattr(site.rl, "close"):
            try:
                site.rl.close()
            except Exception:
                pass
    return exit_code


def main() -> int:
    return run_worker(sys.argv[1:])


if __name__ == "__main__":
    raise SystemExit(main())
