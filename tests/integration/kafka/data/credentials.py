from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[4]


def _read_env_file(path: Path) -> dict[str, str]:
    if not path.is_file():
        return {}
    values: dict[str, str] = {}
    for line in path.read_text(encoding="utf-8").splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("#") or "=" not in stripped:
            continue
        key, value = stripped.split("=", 1)
        values[key.strip()] = value.strip().strip('"').strip("'")
    return values


@dataclass(frozen=True)
class Credential:
    username: str
    password: str


@dataclass(frozen=True)
class Credentials:
    admin: Credential
    producer: Credential
    consumer: Credential

    def for_role(self, role: str) -> Credential:
        if role == "admin":
            return self.admin
        if role == "producer":
            return self.producer
        if role == "consumer":
            return self.consumer
        raise ValueError(f"unknown credential role: {role}")


def load_credentials(env_file: Path | None = None) -> Credentials:
    path = env_file or PROJECT_ROOT / ".env"
    file_values = _read_env_file(path)

    def pick(name: str, default: str | None = None) -> str:
        value = os.environ.get(name) or file_values.get(name)
        if value:
            return value
        if default is not None:
            return default
        raise RuntimeError(f"missing environment variable: {name}")

    return Credentials(
        admin=Credential(
            pick("REDPANDA_ADMIN_USER", "admin"),
            pick("REDPANDA_ADMIN_PASSWORD"),
        ),
        producer=Credential(
            pick("REDPANDA_PRODUCER_USER", "producer"),
            pick("REDPANDA_PRODUCER_PASSWORD"),
        ),
        consumer=Credential(
            pick("REDPANDA_CONSUMER_USER", "consumer"),
            pick("REDPANDA_CONSUMER_PASSWORD"),
        ),
    )
