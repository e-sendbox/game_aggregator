from __future__ import annotations

import pathlib
from datetime import datetime, timedelta, timezone

import pytest
import redis

from src.db import Database
from src.services.parser_service import ParserService
from src.services.researcher_service import ResearcherService

FIXTURES = pathlib.Path(__file__).parent / "fixtures"


@pytest.fixture
def config() -> dict:
    """Тестовый конфиг: файловая БД, без сети."""
    return {
        "research": {
            "list_url": "https://www.metacritic.com/browse/game/all/all/all-time/new/",
            "max_pages": 10,
        },
        "db": {"url": "sqlite://"},
        "redis": {
            "url": "redis://localhost:6379/0",
            "stream": "research:collect",
            "socket_timeout_seconds": 5.0,
            "page_write_attempts": 3,
        },
        "http": {
            "timeout": 30,
            "pause_between_requests": 0,
            "request_attempts": 1,
            "user_agent": "test",
        },
        "comments": {"limit": 20},
        "analyze": {"limit": 100, "workers": 2, "prompt": "analyze_batch.txt"},
        "letsplay": {"search_limit": 5, "max_age_days": 30, "summary_min_len": 200, "timeout": 5},
        "llm": {
            "provider": "opencode_go",
            "timeout": 5,
            "prompts_dir": "prompts",
            "opencode_go": {
                "base_url": "https://zen.test/v1",
                "model": "test-model",
                "temperature": 0.1,
                "api_key_env": "ZEN_API_KEY",
            },
        },
        "embedding": {
            "provider": "jina",
            "timeout": 5,
            "jina": {
                "base_url": "https://jina.test/v1",
                "model": "test-embedding",
                "dimensions": 768,
                "api_key_env": "JINA_API_KEY",
                "task_passage": "retrieval.passage",
                "task_query": "retrieval.query",
            },
        },
        "logging": {"dir": "logs", "access_file": "access.log", "error_file": "error.log"},
    }


@pytest.fixture
def db(tmp_path, config) -> Database:
    """Файловая БД во временной папке (потоки ThreadPoolExecutor получают свои соединения)."""
    database = Database(f"sqlite:///{tmp_path / 'test.db'}")
    database.init_schema()
    return database


class FakeLogger:
    """Заглушка логгера: собирает info/error в списки."""

    def __init__(self) -> None:
        self.infos: list[str] = []
        self.errors: list[str] = []
        self.activity_msgs: list[str] = []

    def info(self, message: str) -> None:
        self.infos.append(message)

    def error(self, message: str) -> None:
        self.errors.append(message)

    def activity(self, message: str) -> None:
        self.activity_msgs.append(message)

    def close(self) -> None:
        pass


@pytest.fixture
def logger() -> FakeLogger:
    """Заглушка логгера."""
    return FakeLogger()


class FakeMc:
    """Заглушка HTTP-клиента: отдаёт HTML из фикстур по URL."""

    def __init__(self) -> None:
        self.base_url = "https://www.metacritic.com"
        self.calls: list[str] = []

    def game_url(self, slug: str) -> str:
        return f"{self.base_url}/game/{slug}/"

    def review_url(self, slug: str, review_type: str) -> str:
        return f"{self.base_url}/game/{slug}/{review_type}-reviews/"

    def get_slow(self, url: str) -> str:
        self.calls.append(url)
        if url.endswith("/game/"):
            return (FIXTURES / "home_page.html").read_text(encoding="utf-8")
        if "browse/game" in url:
            return (FIXTURES / "listing.html").read_text(encoding="utf-8")
        if "user-reviews" in url:
            return (FIXTURES / "user_reviews.html").read_text(encoding="utf-8")
        if "critic-reviews" in url:
            return (FIXTURES / "critic_reviews.html").read_text(encoding="utf-8")
        return (FIXTURES / "game_page.html").read_text(encoding="utf-8")


@pytest.fixture
def mc() -> FakeMc:
    """Заглушка HTTP-клиента."""
    return FakeMc()


class FakePw:
    """Заглушка Playwright-клиента: отдаёт HTML карточек отзывов."""

    def __init__(self) -> None:
        self.calls: list[str] = []

    async def get_platform_options(self, url: str) -> list[str]:
        self.calls.append(url)
        return ["PC", "PlayStation 5"]

    async def get_reviews(self, url: str, platform_name: str, limit: int) -> str:
        self.calls.append(url)
        if "critic-reviews" in url:
            return (FIXTURES / "critic_reviews.html").read_text(encoding="utf-8")
        return (FIXTURES / "user_reviews.html").read_text(encoding="utf-8")


@pytest.fixture
def pw() -> FakePw:
    """Заглушка Playwright-клиента."""
    return FakePw()


class FakeLLM:
    """Заглушка LLM-клиента: возвращает ответы по имени промпта или ошибку."""

    def __init__(self) -> None:
        self.calls: list[tuple] = []
        self.fail = False

    def ping(self) -> str:
        return "test-model"

    def summarize(self, prompt_name: str, game_title: str, game_description: str, comments: str,
                  extra: dict | None = None) -> str:
        self.calls.append((prompt_name, game_title, game_description, comments))
        if self.fail:
            raise RuntimeError("LLM down")
        if prompt_name == "letsplay_search.txt":
            return "elden ring letsplay"
        if prompt_name == "letsplay_pick.txt":
            return "abc123"
        if prompt_name == "letsplay_summary.txt":
            return ("Игра отличная. Боссы сложные, графика красивая, мир огромный. "
                    "Блогеру понравилась боевая система и исследование. "
                    "Из минусов — повторяющиеся подземелья и затянутый эндгейм. "
                    "В целом летсплей показывает игру с лучшей стороны, "
                    "рекомендуется к просмотру всем фанатам жанра. " * 3)
        return "Что хорошо:\n- отлично\nЧто плохо:\n- скучно\nОсобенности игры:\n- инди"


@pytest.fixture
def llm() -> FakeLLM:
    """Заглушка LLM-клиента."""
    return FakeLLM()


class FakeYtDlp:
    """Заглушка yt-dlp: возвращает фиксированные ролики и субтитры."""

    def __init__(self) -> None:
        self.calls: list[str] = []
        # вчерашняя дата — заведомо в окне letsplay.max_age_days (не зависит от календаря)
        self.upload_date = (datetime.now(timezone.utc) - timedelta(days=1)).strftime("%Y%m%d")

    def search(self, query: str, limit: int) -> list[dict]:
        self.calls.append(f"search:{query}")
        return [{
            "video_id": "abc123",
            "title": "Elden Ring Letsplay",
            "channel": "TestChannel",
            "views": 1000,
            "upload_date": self.upload_date,
            "url": "https://www.youtube.com/watch?v=abc123",
        }]

    def get_video(self, video_id: str) -> dict:
        self.calls.append(f"video:{video_id}")
        return {
            "video_id": video_id,
            "title": "Elden Ring Letsplay",
            "channel": "TestChannel",
            "views": 1000,
            "upload_date": self.upload_date,
            "url": f"https://www.youtube.com/watch?v={video_id}",
        }

    def get_transcript(self, video_id: str) -> str:
        self.calls.append(f"transcript:{video_id}")
        return "Это текст субтитров летсплея. Игра отличная, боссы сложные, графика красивая."


@pytest.fixture
def ytdlp() -> FakeYtDlp:
    """Заглушка yt-dlp."""
    return FakeYtDlp()


class FakePipeline:
    """Мини-эмуляция redis pipeline для WATCH/MULTI сценариев RunRegistry."""

    def __init__(self, client: "FakeRedisClient") -> None:
        self.client = client
        self.watched: dict[str, int] = {}
        self.commands: list[tuple] = []
        self._buffering = False

    def __enter__(self) -> "FakePipeline":
        return self

    def __exit__(self, exc_type, exc, tb) -> bool:
        self.reset()
        return False

    def reset(self) -> None:
        self.watched.clear()
        self.commands.clear()
        self._buffering = False

    def close(self) -> None:
        self.reset()

    def watch(self, *keys: str) -> bool:
        for key in keys:
            self.watched[key] = self.client.versions.get(key, 0)
        return True

    def unwatch(self) -> bool:
        self.watched.clear()
        return True

    def multi(self) -> "FakePipeline":
        self._buffering = True
        return self

    def get(self, key: str):
        if self._buffering:
            self.commands.append(("get", key))
            return self
        return self.client.get(key)

    def set(
        self,
        key: str,
        value: str,
        ex: float | None = None,
        nx: bool = False,
    ):
        if self._buffering:
            self.commands.append(("set", key, value, ex, nx))
            return self
        return self.client.set(key, value, ex=ex, nx=nx)

    def delete(self, *keys: str):
        if self._buffering:
            self.commands.append(("delete", keys))
            return self
        return self.client.delete(*keys)

    def execute(self) -> list:
        if not self._buffering:
            raise RuntimeError("pipeline is not in multi mode")
        hook = self.client.before_pipeline_execute
        if hook is not None:
            hook()
        for key, version in self.watched.items():
            if self.client.versions.get(key, 0) != version:
                self.reset()
                raise redis.WatchError("watched key changed")
        commands = list(self.commands)
        self.reset()
        results = []
        for command in commands:
            name = command[0]
            if name == "get":
                results.append(self.client.get(command[1]))
            elif name == "set":
                _, key, value, ex, nx = command
                results.append(self.client.set(key, value, ex=ex, nx=nx))
            elif name == "delete":
                results.append(self.client.delete(*command[1]))
        return results


class FakeRedisClient:
    """Низкоуровневая заглушка redis.Redis для unit-тестов потокового сбора."""

    def __init__(self) -> None:
        self.streams: dict[str, list[tuple[str, dict[str, str]]]] = {}
        self.ops: list[tuple[str, str]] = []
        self.kv: dict[str, str] = {}
        self.ttl: dict[str, float] = {}
        self.versions: dict[str, int] = {}
        self.xadd_attempts = 0
        self.fail_xadd_before_write = 0
        self.fail_xadd_after_write = 0
        self.fail_set_before_write = 0
        self.before_pipeline_execute = None
        self._sequence = 0

    def _bump_version(self, key: str) -> None:
        self.versions[key] = self.versions.get(key, 0) + 1

    def ping(self) -> bool:
        return True

    def pipeline(self, transaction: bool = True, **kwargs) -> FakePipeline:
        return FakePipeline(self)

    def get(self, key: str) -> str | None:
        self.ops.append(("get", key))
        return self.kv.get(key)

    def set(
        self,
        key: str,
        value: str,
        ex: float | None = None,
        nx: bool = False,
    ) -> bool | None:
        if self.fail_set_before_write > 0:
            self.fail_set_before_write -= 1
            raise ConnectionError("redis set unavailable")
        if nx and key in self.kv:
            return None
        self.kv[key] = str(value)
        self._bump_version(key)
        if ex is None:
            self.ttl.pop(key, None)
        else:
            self.ttl[key] = float(ex)
        self.ops.append(("set", key))
        return True

    def delete(self, *keys: str) -> int:
        deleted = 0
        for key in keys:
            if key in self.kv:
                del self.kv[key]
                self.ttl.pop(key, None)
                deleted += 1
            self._bump_version(key)
            self.ops.append(("delete", key))
        return deleted

    def expire(self, key: str, seconds: float) -> bool:
        self.ops.append(("expire", key))
        if key not in self.kv:
            return False
        self.ttl[key] = float(seconds)
        self._bump_version(key)
        return True

    def xadd(self, stream: str, fields: dict[str, str]) -> str:
        self.xadd_attempts += 1
        if self.fail_xadd_before_write > 0:
            self.fail_xadd_before_write -= 1
            raise ConnectionError("redis xadd unavailable")
        self._sequence += 1
        entry_id = f"{self._sequence}-0"
        self.streams.setdefault(stream, []).append((entry_id, dict(fields)))
        self.ops.append(("xadd", stream))
        if self.fail_xadd_after_write > 0:
            self.fail_xadd_after_write -= 1
            raise ConnectionError("redis xadd response lost")
        return entry_id

    def xrange(
        self,
        stream: str,
        min: str = "-",
        max: str = "+",
    ) -> list[tuple[str, dict[str, str]]]:
        return [
            (entry_id, dict(fields))
            for entry_id, fields in self.streams.get(stream, [])
        ]

    def xdel(self, stream: str, *entry_ids: str) -> int:
        ids = set(entry_ids)
        entries = self.streams.get(stream, [])
        remaining = [
            (entry_id, fields)
            for entry_id, fields in entries
            if entry_id not in ids
        ]
        deleted = len(entries) - len(remaining)
        self.streams[stream] = remaining
        for entry_id in entry_ids:
            self.ops.append(("xdel", f"{stream}:{entry_id}"))
        return deleted


@pytest.fixture
def fake_redis_client() -> FakeRedisClient:
    return FakeRedisClient()


@pytest.fixture
def service(config, db, mc, logger, pw, llm, ytdlp) -> ResearcherService:
    """ResearcherService с заглушками вместо сети."""
    return ResearcherService(config, db, mc, logger, pw, llm, ytdlp)


@pytest.fixture
def parser() -> ParserService:
    """Парсер без состояния."""
    return ParserService()
