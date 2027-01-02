from __future__ import annotations

import os
import time
from pathlib import Path
from typing import Any, Iterable

import yaml

from web.auth import hash_password

TEST_USERNAME = "auth-test-user"
TEST_PASSWORD = "auth-test-password"
COLON_PASSWORD = "auth:test:password"
NEW_PASSWORD = "auth-test-new-password"
TEST_REALM = "Auth Test Realm"
TEST_CSRF_SECRET = "auth-test-csrf-secret-0123456789abcdef0123456789"
NEW_CSRF_SECRET = "auth-test-csrf-secret-new-0123456789abcdef012345"

TEST_PASSWORD_HASH = hash_password(TEST_PASSWORD)
COLON_PASSWORD_HASH = hash_password(COLON_PASSWORD)
NEW_PASSWORD_HASH = hash_password(NEW_PASSWORD)


def build_auth_config(
    tmp_path: Path,
    *,
    username: str = TEST_USERNAME,
    password: str | None = TEST_PASSWORD,
    password_hash: str | None = None,
    realm: str = TEST_REALM,
    csrf_secret: str = TEST_CSRF_SECRET,
    config_path: Path | str | None = None,
    db_path: Path | str | None = None,
    log_dir: Path | str | None = None,
) -> dict[str, Any]:
    """Собирает минимальный конфиг приложения для проверок авторизации."""
    config_file = Path(config_path) if config_path is not None else tmp_path / "config.yaml"
    database_file = Path(db_path) if db_path is not None else tmp_path / "auth.db"
    logs_dir = Path(log_dir) if log_dir is not None else tmp_path / "logs"
    if password_hash is None:
        if password is None:
            raise ValueError("нужен password или password_hash")
        password_hash = hash_password(password)

    config: dict[str, Any] = {
        "research": {
            "list_url": "http://127.0.0.1:9/browse/game/all/all/all-time/new/",
            "max_pages": 1,
            "days_back": 1,
        },
        "db": {"url": f"sqlite:///{database_file.as_posix()}"},
        "http": {
            "timeout": 1,
            "pause_between_requests": 0,
            "request_attempts": 1,
            "user_agent": "auth-integration-test",
        },
        "broker": {"enabled": False},
        "logging": {
            "dir": str(logs_dir),
            "access_file": "access.log",
            "error_file": "error.log",
        },
        "schedule": {"enabled": False, "cron": "0 0 * * *"},
        "web": {
            "host": "127.0.0.1",
            "port": 8000,
            "auth": {
                "username": username,
                "password_hash": password_hash,
                "realm": realm,
                "csrf_secret": csrf_secret,
            },
        },
        "_config_path": str(config_file),
    }
    write_auth_config(config_file, config)
    return config


def read_auth_config(config_path: Path | str) -> dict[str, Any]:
    with Path(config_path).open(encoding="utf-8") as fh:
        return yaml.safe_load(fh) or {}


def write_auth_config(config_path: Path | str, config: dict[str, Any], *, bump_mtime: bool = True) -> None:
    path = Path(config_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    clean = {k: v for k, v in config.items() if not str(k).startswith("_")}
    with path.open("w", encoding="utf-8") as fh:
        yaml.safe_dump(clean, fh, allow_unicode=True, sort_keys=False)
    if bump_mtime:
        stat = path.stat()
        # Гарантируем смену ключа кеша AuthConfigProvider (mtime_ns) даже при быстрой перезаписи.
        os.utime(path, ns=(stat.st_atime_ns, max(stat.st_mtime_ns, time.time_ns()) + 1_000_000))


def rewrite_auth_config(
    config_path: Path | str,
    *,
    password: str | None = None,
    password_hash: str | None = None,
    csrf_secret: str | None = None,
    fields: dict[str, Any] | None = None,
    clear_fields: Iterable[str] = (),
) -> dict[str, Any]:
    config = read_auth_config(config_path)
    auth = config.setdefault("web", {}).setdefault("auth", {})
    if password is not None:
        auth["password_hash"] = hash_password(password)
    if password_hash is not None:
        auth["password_hash"] = password_hash
    if csrf_secret is not None:
        auth["csrf_secret"] = csrf_secret
    if fields:
        auth.update(fields)
    for field in clear_fields:
        auth[field] = ""
    write_auth_config(config_path, config)
    return config
