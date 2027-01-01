from __future__ import annotations

from typing import Any


class IdleRunRegistry:
    """Заглушка RunRegistry для /api/run/active без подключения к Redis."""

    def get_active(self, now: float | None = None) -> dict[str, Any] | None:
        return None
