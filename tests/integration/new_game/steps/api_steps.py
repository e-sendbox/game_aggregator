from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any

from tests.integration.new_game.clients.api_client import ApiTestClient


@dataclass
class ApiResponse:
    status_code: int
    body: Any
    raw_text: str


class ApiSteps:
    def __init__(self, api: ApiTestClient) -> None:
        self.api = api

    @staticmethod
    def _wrap(response: Any) -> ApiResponse:
        try:
            body = response.json()
        except Exception:
            body = None
        return ApiResponse(
            status_code=int(response.status_code),
            body=body,
            raw_text=str(getattr(response, "text", "")),
        )

    def post_run(self, payload: dict[str, Any] | None = None) -> ApiResponse:
        return self._wrap(self.api.post_run(payload))

    def get_active(self) -> ApiResponse:
        return self._wrap(self.api.get_active())

    def get(self, path: str, **kwargs: Any) -> ApiResponse:
        return self._wrap(self.api.get(path, **kwargs))

    def post(self, path: str, **kwargs: Any) -> ApiResponse:
        return self._wrap(self.api.post(path, **kwargs))

    def run_scheduled(self) -> None:
        self.api.run_scheduled()

    def start_worker_via_web(
        self,
        run_type: str = "research",
        *,
        reset: bool = False,
        trigger: str = "принудительно",
        game_ids: list[int] | None = None,
    ) -> tuple[bool, dict[str, Any] | None]:
        return self.api.start_worker_via_web(
            run_type,
            reset=reset,
            trigger=trigger,
            game_ids=game_ids,
        )

    def active_body(self) -> dict[str, Any]:
        response = self.get_active()
        if isinstance(response.body, dict):
            return response.body
        return json.loads(response.raw_text or "{}")
