from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

from ..data.credentials import Credential, Credentials, load_credentials

DEFAULT_BOOTSTRAP_SERVERS = "localhost:19092"
DEFAULT_CLIENT_ID = "game-aggregator-integration"


@dataclass(frozen=True)
class BrokerSettings:
    bootstrap_servers: str
    credentials: Credentials


def load_broker_settings(env_file: Path | None = None) -> BrokerSettings:
    return BrokerSettings(
        bootstrap_servers=os.environ.get(
            "REDPANDA_BOOTSTRAP_SERVERS", DEFAULT_BOOTSTRAP_SERVERS
        ),
        credentials=load_credentials(env_file),
    )


def base_config(
    credential: Credential,
    settings: BrokerSettings,
    *,
    with_sasl: bool = True,
    client_id: str = DEFAULT_CLIENT_ID,
) -> dict[str, object]:
    config: dict[str, object] = {
        "bootstrap.servers": settings.bootstrap_servers,
        "client.id": client_id,
        "log_level": 0,
        "socket.timeout.ms": 5000,
    }
    if with_sasl:
        config.update(
            {
                "security.protocol": "SASL_PLAINTEXT",
                "sasl.mechanism": "SCRAM-SHA-256",
                "sasl.username": credential.username,
                "sasl.password": credential.password,
            }
        )
    else:
        config["security.protocol"] = "PLAINTEXT"
    return config


def producer_config(
    credential: Credential,
    settings: BrokerSettings,
    *,
    client_id: str = "game-aggregator-test-producer",
    with_sasl: bool = True,
    **overrides: object,
) -> dict[str, object]:
    config = base_config(
        credential, settings, with_sasl=with_sasl, client_id=client_id
    )
    config.update(
        {
            "message.timeout.ms": 5000,
            "partitioner": "murmur2_random",
            "acks": "all",
            "enable.idempotence": True,
            "linger.ms": 10,
            "sticky.partitioning.linger.ms": 0,
            "compression.type": "zstd",
        }
    )
    config.update(overrides)
    return config


def consumer_config(
    credential: Credential,
    settings: BrokerSettings,
    *,
    group_id: str,
    auto_offset_reset: str = "earliest",
    client_id: str = "game-aggregator-test-consumer",
    with_sasl: bool = True,
    **overrides: object,
) -> dict[str, object]:
    config = base_config(
        credential, settings, with_sasl=with_sasl, client_id=client_id
    )
    config.update(
        {
            "group.id": group_id,
            "enable.auto.commit": False,
            "auto.offset.reset": auto_offset_reset,
            "session.timeout.ms": 6000,
            "heartbeat.interval.ms": 2000,
            "max.poll.interval.ms": 30000,
            "fetch.wait.max.ms": 50,
        }
    )
    config.update(overrides)
    return config


def admin_config(
    credential: Credential,
    settings: BrokerSettings,
    *,
    client_id: str = "game-aggregator-test-admin",
) -> dict[str, object]:
    config = base_config(credential, settings, client_id=client_id)
    config["request.timeout.ms"] = 10000
    return config
