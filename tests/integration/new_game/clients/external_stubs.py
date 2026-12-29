from __future__ import annotations

from typing import Any


class StubPlaywrightClient:
    def __init__(
        self,
        *,
        platform_options: list[str] | None = None,
        reviews_by_type: dict[str, str] | None = None,
    ) -> None:
        self.platform_options = list(
            platform_options if platform_options is not None else []
        )
        self.reviews_by_type = dict(reviews_by_type or {})
        self.platform_calls: list[str] = []
        self.review_calls: list[tuple[str, str, int]] = []

    async def get_platform_options(self, url: str) -> list[str]:
        self.platform_calls.append(url)
        return list(self.platform_options)

    async def get_reviews(self, url: str, platform_name: str, limit: int) -> str:
        self.review_calls.append((url, platform_name, limit))
        if "critic-reviews" in url:
            return self.reviews_by_type.get("critic", "")
        return self.reviews_by_type.get("user", "")


class StubLlmClient:
    def __init__(self, summary: str = "Краткое резюме комментариев.") -> None:
        self.summary = summary
        self.calls: list[tuple[str, str, str, str]] = []
        self.fail: Exception | None = None

    def ping(self) -> str:
        return "stub-model"

    def summarize(
        self,
        prompt_name: str,
        game_title: str,
        game_description: str,
        comments: str,
        extra: dict | None = None,
    ) -> str:
        self.calls.append((prompt_name, game_title, game_description, comments))
        if self.fail is not None:
            raise self.fail
        return self.summary


class StubEmbeddingClient:
    def __init__(self) -> None:
        self.calls: list[list[str]] = []

    def ping(self) -> str:
        return "stub-embedding"

    def embed(self, texts: list[str], task: str | None = None) -> list[list[float]]:
        self.calls.append(list(texts))
        return [[0.0] * 8 for _ in texts]


class StubYtDlpClient:
    def __init__(self) -> None:
        self.calls: list[str] = []

    def search(self, query: str, limit: int) -> list[dict[str, Any]]:
        self.calls.append(f"search:{query}")
        return []

    def get_video(self, video_id: str) -> dict[str, Any]:
        self.calls.append(f"video:{video_id}")
        raise RuntimeError("stub yt-dlp: no video")

    def get_transcript(self, video_id: str) -> str:
        self.calls.append(f"transcript:{video_id}")
        return ""


def make_stubs(
    *,
    platform_options: list[str] | None = None,
    reviews_by_type: dict[str, str] | None = None,
) -> dict[str, Any]:
    return {
        "pw": StubPlaywrightClient(
            platform_options=platform_options,
            reviews_by_type=reviews_by_type,
        ),
        "llm": StubLlmClient(),
        "embedding": StubEmbeddingClient(),
        "ytdlp": StubYtDlpClient(),
    }


def apply_stubs_to_site(site: Any, stubs: dict[str, Any]) -> None:
    site.pw = stubs["pw"]
    site.llm = stubs["llm"]
    site.embedding = stubs["embedding"]
    site.ytdlp = stubs["ytdlp"]
    service = getattr(site, "service", None)
    if service is not None:
        service.pw = stubs["pw"]
        service.llm = stubs["llm"]
        service.ytdlp = stubs["ytdlp"]
