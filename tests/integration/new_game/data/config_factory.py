from __future__ import annotations

from pathlib import Path
from typing import Any

import yaml

from web.auth import hash_password

REPO_ROOT = Path(__file__).resolve().parents[4]

TEST_AUTH_USERNAME = "new-game-test-user"
TEST_AUTH_PASSWORD = "new-game-test-password"
TEST_AUTH_REALM = "Metacritic Research Test"
TEST_AUTH_CSRF_SECRET = "new-game-test-csrf-secret-0123456789abcdef0123456789"
TEST_AUTH_PASSWORD_HASH = hash_password(TEST_AUTH_PASSWORD)


def repo_root() -> Path:
    return REPO_ROOT


def build_new_game_config(
    *,
    emulator_url: str,
    db_path: Path | str,
    redis_url: str,
    log_dir: Path | str,
    days_back: int = 1,
    max_pages: int = 10,
    stream: str = "research:collect",
    request_attempts: int = 1,
    http_timeout: float = 2.0,
    page_write_attempts: int = 3,
    run_initial_ttl_seconds: float = 60.0,
    socket_timeout_seconds: float = 1.0,
    pause_between_requests: float = 0.0,
    config_path: Path | str | None = None,
) -> dict[str, Any]:
    """Собирает конфиг приложения, изолированный от реальной сети, БД и Redis."""
    config: dict[str, Any] = {
        "research": {
            "list_url": f"{emulator_url}/browse/game/all/all/all-time/new/",
            "max_pages": max_pages,
            "days_back": days_back,
        },
        "db": {"url": f"sqlite:///{Path(db_path).as_posix()}"},
        "redis": {
            "url": redis_url,
            "stream": stream,
            "socket_timeout_seconds": socket_timeout_seconds,
            "page_write_attempts": page_write_attempts,
            "run_initial_ttl_seconds": run_initial_ttl_seconds,
        },
        "http": {
            "timeout": http_timeout,
            "pause_between_requests": pause_between_requests,
            "request_attempts": request_attempts,
            "user_agent": "new-game-integration-test",
        },
        "comments": {"limit": 20},
        "analyze": {
            "limit": 20,
            "workers": 2,
            "prompt": "analyze_batch.txt",
        },
        "letsplay": {
            "search_limit": 5,
            "max_age_days": 30,
            "summary_min_len": 200,
            "timeout": 5,
            "pause_between_requests": 0,
        },
        "broker": {
            "enabled": False,
            "bootstrap_servers": "127.0.0.1:19092",
            "client_id": "new-game-tests",
            "consumer_group": "new-game-tests",
            "security": {"enabled": False},
        },
        "llm": {
            "provider": "opencode_go",
            "timeout": 2,
            "prompts_dir": str(REPO_ROOT / "prompts"),
            "opencode_go": {
                "base_url": "http://127.0.0.1:9/v1",
                "model": "test-model",
                "temperature": 0.1,
                "api_key_env": "NEW_GAME_TEST_LLM_KEY",
            },
        },
        "embedding": {
            "provider": "jina",
            "timeout": 2,
            "jina": {
                "base_url": "http://127.0.0.1:9/v1",
                "model": "test-embedding",
                "dimensions": 8,
                "api_key_env": "NEW_GAME_TEST_EMBEDDING_KEY",
                "task_passage": "retrieval.passage",
                "task_query": "retrieval.query",
            },
        },
        "logging": {
            "dir": str(log_dir),
            "access_file": "access.log",
            "error_file": "error.log",
        },
        "schedule": {"enabled": False, "cron": "0 0 * * *"},
        "web": {
            "host": "127.0.0.1",
            "port": 8000,
            "auth": {
                "username": TEST_AUTH_USERNAME,
                "password_hash": TEST_AUTH_PASSWORD_HASH,
                "realm": TEST_AUTH_REALM,
                "csrf_secret": TEST_AUTH_CSRF_SECRET,
            },
        },
        "_config_path": str(config_path) if config_path is not None else "",
    }
    return config


def write_config_file(path: Path | str, config: dict[str, Any]) -> Path:
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    clean = {k: v for k, v in config.items() if not str(k).startswith("_")}
    with target.open("w", encoding="utf-8") as fh:
        yaml.safe_dump(clean, fh, allow_unicode=True, sort_keys=False)
    return target


def save_config(config: dict[str, Any]) -> Path:
    raw_path = config.get("_config_path")
    if not raw_path:
        raise ValueError("config has no _config_path")
    return write_config_file(Path(raw_path), config)
