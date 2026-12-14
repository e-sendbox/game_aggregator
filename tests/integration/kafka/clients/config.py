from __future__ import annotations

import uuid

from ..data.credentials import Credentials


class KafkaConnection:
    """Собирает конфиги confluent-kafka и скрывает SASL/SCRAM."""

    def __init__(
        self,
        bootstrap_servers: str,
        security_protocol: str = "SASL_PLAINTEXT",
        sasl_mechanism: str = "SCRAM-SHA-256",
    ) -> None:
        self.bootstrap_servers = bootstrap_servers
        self.security_protocol = security_protocol
        self.sasl_mechanism = sasl_mechanism

    def base(self, credentials: Credentials | None) -> dict:
        config: dict = {
            "bootstrap.servers": self.bootstrap_servers,
            "client.id": f"pytest-{uuid.uuid4().hex[:8]}",
        }
        if credentials is None:
            config["security.protocol"] = "PLAINTEXT"
        else:
            config.update(
                {
                    "security.protocol": self.security_protocol,
                    "sasl.mechanism": self.sasl_mechanism,
                    "sasl.username": credentials.username,
                    "sasl.password": credentials.password,
                }
            )
        return config

    def admin_config(self, credentials: Credentials | None) -> dict:
        return {
            **self.base(credentials),
            "socket.timeout.ms": 5000,
            "request.timeout.ms": 5000,
        }

    def producer_config(
        self,
        credentials: Credentials | None,
        **overrides,
    ) -> dict:
        config = {
            **self.base(credentials),
            "acks": "all",
            "enable.idempotence": True,
            "linger.ms": 10,
            "sticky.partitioning.linger.ms": 0,
            "compression.type": "zstd",
            "message.timeout.ms": 10000,
            "socket.timeout.ms": 5000,
            "request.timeout.ms": 5000,
        }
        config.update(overrides)
        return config

    def consumer_config(
        self,
        credentials: Credentials | None,
        group: str,
        auto_offset_reset: str = "earliest",
        **overrides,
    ) -> dict:
        config = {
            **self.base(credentials),
            "group.id": group,
            "auto.offset.reset": auto_offset_reset,
            "enable.auto.commit": False,
            "enable.auto.offset.store": True,
            "session.timeout.ms": 6000,
            "heartbeat.interval.ms": 2000,
            "max.poll.interval.ms": 30000,
            "fetch.wait.max.ms": 50,
            "socket.timeout.ms": 5000,
            "request.timeout.ms": 5000,
        }
        config.update(overrides)
        return config
