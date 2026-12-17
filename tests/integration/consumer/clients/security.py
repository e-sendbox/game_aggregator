from __future__ import annotations

import subprocess
from pathlib import Path

from .config import ConsumerSettings, PROJECT_ROOT


class RedpandaSecurityAdmin:
    def __init__(self, settings: ConsumerSettings) -> None:
        self._settings = settings

    @staticmethod
    def _redact(text: str, secrets: list[str]) -> str:
        for secret in secrets:
            if secret:
                text = text.replace(secret, "***")
        return text

    def _run(
        self,
        args: list[str],
        *,
        admin: bool,
        secrets: list[str],
    ) -> str:
        command = ["docker", "compose", "exec", "-T", "redpanda", "rpk"]
        if admin:
            command.extend(
                [
                    "-X",
                    f"user={self._settings.username}",
                    "-X",
                    f"pass={self._settings.password}",
                    "-X",
                    "sasl.mechanism=SCRAM-SHA-256",
                ]
            )
        command.extend(args)
        result = subprocess.run(
            command,
            cwd=str(PROJECT_ROOT),
            capture_output=True,
            text=True,
            timeout=30,
        )
        if result.returncode != 0:
            details = self._redact(
                (result.stderr or result.stdout or "").strip(),
                [*secrets, self._settings.password],
            )
            raise RuntimeError(
                f"rpk {' '.join(args[:2])} failed: {details}"
            )
        return result.stdout

    def create_user(self, username: str, password: str) -> None:
        self._run(
            [
                "security",
                "user",
                "create",
                username,
                "--password",
                password,
                "--mechanism",
                "SCRAM-SHA-256",
            ],
            admin=False,
            secrets=[password],
        )

    def update_password(self, username: str, password: str) -> None:
        self._run(
            [
                "security",
                "user",
                "update",
                username,
                "--new-password",
                password,
                "--mechanism",
                "SCRAM-SHA-256",
            ],
            admin=False,
            secrets=[password],
        )

    def delete_user(self, username: str) -> None:
        try:
            self._run(
                ["security", "user", "delete", username],
                admin=False,
                secrets=[],
            )
        except RuntimeError:
            pass

    def grant_consumer_access(
        self,
        username: str,
        *,
        topic_prefix: str,
        group_id: str,
    ) -> None:
        principal = f"User:{username}"
        self._run(
            [
                "acl",
                "create",
                "--allow-principal",
                principal,
                "--operation",
                "read",
                "--operation",
                "describe",
                "--topic",
                topic_prefix,
                "--resource-pattern-type",
                "prefixed",
            ],
            admin=True,
            secrets=[],
        )
        self._run(
            [
                "acl",
                "create",
                "--allow-principal",
                principal,
                "--operation",
                "read",
                "--operation",
                "describe",
                "--group",
                group_id,
                "--resource-pattern-type",
                "literal",
            ],
            admin=True,
            secrets=[],
        )

    def revoke_principal(self, username: str) -> None:
        try:
            self._run(
                [
                    "acl",
                    "delete",
                    "--allow-principal",
                    f"User:{username}",
                    "--no-confirm",
                ],
                admin=True,
                secrets=[],
            )
        except RuntimeError:
            pass
