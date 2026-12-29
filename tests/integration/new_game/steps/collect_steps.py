from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, timezone
from typing import Any, Callable


@dataclass
class CollectResult:
    summary: dict[str, Any] | None
    error: BaseException | None


class CollectSteps:
    def __init__(self, site: Any = None, service: Any = None) -> None:
        self.site = site
        self.service = service

    @staticmethod
    def default_today() -> date:
        return datetime.now(timezone.utc).date()

    def call_collect_to_redis(
        self,
        service: Any,
        run_id: str,
        today: date | None = None,
        days_back: int = 1,
    ) -> CollectResult:
        try:
            summary = service.collect_to_redis(
                run_id,
                today or self.default_today(),
                days_back=days_back,
            )
            return CollectResult(summary=summary, error=None)
        except BaseException as exc:  # noqa: BLE001
            return CollectResult(summary=None, error=exc)

    def call_collect_new_games(
        self,
        site: Any,
        run_id: str,
        today: date | None = None,
        days_back: int = 1,
    ) -> CollectResult:
        started_at = datetime.now(timezone.utc)
        try:
            result = site.collect_new_games(
                run_id,
                today or started_at.date(),
                started_at,
                days_back=days_back,
            )
            return CollectResult(summary=result, error=None)
        except BaseException as exc:  # noqa: BLE001
            return CollectResult(summary=None, error=exc)

    def call_research_new_game(self, site: Any, trigger: str = "принудительно") -> CollectResult:
        try:
            site.research_new_game(trigger)
            return CollectResult(summary={}, error=None)
        except BaseException as exc:  # noqa: BLE001
            return CollectResult(summary=None, error=exc)

    def call_research_upd_game(
        self,
        site: Any,
        trigger: str = "принудительно",
        research_id: int | None = None,
    ) -> CollectResult:
        try:
            site.research_upd_game(trigger, research_id=research_id)
            return CollectResult(summary={}, error=None)
        except BaseException as exc:  # noqa: BLE001
            return CollectResult(summary=None, error=exc)

    @staticmethod
    def events(site: Any, event_type: str | None = None) -> list[tuple[str, dict]]:
        source = getattr(getattr(site, "rl", None), "events", [])
        if event_type is None:
            return list(source)
        return [item for item in source if item[0] == event_type]

    @staticmethod
    def error_log_messages(site: Any) -> list[str]:
        source = getattr(getattr(site, "rl", None), "errors", [])
        return list(source)


class RecordingWorker:
    """Обёртка CollectWorkerService: пишет факт вызова и делегирует реальную обработку."""

    def __init__(
        self,
        wrapped: Any,
        *,
        before_process: Callable[[str, dict[str, Any]], None] | None = None,
    ) -> None:
        self.wrapped = wrapped
        self.before_process = before_process
        self.calls: list[dict[str, Any]] = []
        self.results: list[dict[str, Any]] = []

    def process(self, run_id: str, **kwargs: Any) -> dict[str, Any]:
        self.calls.append({"run_id": run_id, **kwargs})
        if self.before_process is not None:
            self.before_process(run_id, kwargs)
        result = self.wrapped.process(run_id, **kwargs)
        self.results.append(result)
        return result

    def __getattr__(self, name: str) -> Any:
        return getattr(self.wrapped, name)


class FailingWorker:
    """Заглушка воркера для проверки остановки пайплайна до вызова."""

    def __init__(self) -> None:
        self.calls: list[dict[str, Any]] = []

    def process(self, run_id: str, **kwargs: Any) -> dict[str, Any]:
        self.calls.append({"run_id": run_id, **kwargs})
        raise AssertionError("worker must not be called")


class PipelineRecorder:
    """Оборачивает методы сервиса/воркера, записывая порядок вызовов."""

    def __init__(self, site: Any) -> None:
        self.site = site
        self.service = site.service
        self.calls: list[tuple[str, tuple, dict]] = []
        self._wrap_service_methods()
        wrapped_worker = getattr(site, "collect_worker", None)
        if wrapped_worker is not None and hasattr(wrapped_worker, "process"):
            original_process = wrapped_worker.process

            def process(run_id: str, **kwargs: Any):
                self.calls.append(("process", (run_id,), kwargs))
                return original_process(run_id, **kwargs)

            wrapped_worker.process = process  # type: ignore[attr-defined]

    def _wrap_service_methods(self) -> None:
        names = [
            "collect_to_redis",
            "load_games_for_enrichment",
            "enrich_game_cards",
            "collect_comments",
            "analyze_comments",
            "fill_game_params",
            "finalize_research",
        ]
        for name in names:
            if not hasattr(self.service, name):
                continue
            original = getattr(self.service, name)

            def make_wrapper(method_name: str, func):
                def wrapper(*args: Any, **kwargs: Any):
                    self.calls.append((method_name, args, kwargs))
                    return func(*args, **kwargs)

                return wrapper

            setattr(self.service, name, make_wrapper(name, original))

    def method_names(self) -> list[str]:
        return [name for name, _args, _kwargs in self.calls]
