from __future__ import annotations

import time
from urllib.parse import urlsplit

import requests


class MetacriticClient:
    def __init__(self, config: dict, logger) -> None:
        list_url = config["research"]["list_url"].strip()
        parts = urlsplit(list_url)
        if parts.scheme not in ("http", "https") or not parts.netloc:
            raise ValueError(f"invalid research.list_url: {list_url!r}")
        self.base_url = f"{parts.scheme}://{parts.netloc}"
        self.timeout = config["http"]["timeout"]
        self.pause = config["http"]["pause_between_requests"]
        self.request_attempts = max(
            1, int(config["http"]["request_attempts"])
        )
        self.user_agent = config["http"]["user_agent"]
        self.logger = logger

    def game_url(self, slug: str) -> str:
        return f"{self.base_url}/game/{slug}/"

    def review_url(self, slug: str, review_type: str) -> str:
        return f"{self.base_url}/game/{slug}/{review_type}-reviews/"

    def get_slow(self, url: str) -> str:
        headers = {
            "User-Agent": self.user_agent,
            "Accept-Language": "en-US,en;q=0.9",
        }
        last_error: Exception | None = None
        for attempt in range(1, self.request_attempts + 1):
            try:
                resp = requests.get(url, headers=headers, timeout=self.timeout)
                resp.raise_for_status()
                return resp.text
            except requests.RequestException as exc:
                last_error = exc
                self.logger.error(
                    f"GET {url} attempt {attempt}/{self.request_attempts}: {exc}"
                )
                time.sleep(self.pause * attempt)
        raise RuntimeError(
            f"GET {url} failed after {self.request_attempts} attempts: {last_error}"
        )
