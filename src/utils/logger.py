from __future__ import annotations

import os
import uuid
from datetime import datetime, timezone
from typing import Any


class RunLogger:
    def __init__(
        self,
        log_dir: str,
        access_file: str,
        error_file: str,
        activity_file: str = "activity.log",
        publisher: Any | None = None,
        run_id: str | None = None,
    ) -> None:
        os.makedirs(log_dir, exist_ok=True)
        self.access_path = os.path.join(log_dir, access_file)
        self.error_path = os.path.join(log_dir, error_file)
        # activity_file deprecated: activity.log больше не ведётся.
        self.activity_path = os.path.join(log_dir, activity_file)
        self.access_fh = open(self.access_path, "a", encoding="utf-8")
        self.error_fh = open(self.error_path, "a", encoding="utf-8")
        self.publisher = publisher
        self.run_id = run_id or self._new_run_id()

    @staticmethod
    def _ts() -> str:
        return datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")

    @staticmethod
    def _new_run_id() -> str:
        stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")
        return f"run-{stamp}-{uuid.uuid4().hex[:8]}"

    def attach_publisher(self, publisher: Any | None) -> None:
        self.publisher = publisher

    def start_run(self, run_id: str | None = None) -> str:
        self.run_id = run_id or self._new_run_id()
        return self.run_id

    def write_error_file(self, message: str) -> None:
        self.error_fh.write(f"{self._ts()} ERROR {message}\n")
        self.error_fh.flush()

    def info(self, message: str) -> None:
        self.access_fh.write(f"{self._ts()} INFO  {message}\n")
        self.access_fh.flush()

    def error(
        self,
        message: str,
        *,
        stage: str = "system",
        error_type: str = "Error",
        retryable: bool = False,
        data: dict[str, Any] | None = None,
    ) -> None:
        self.write_error_file(message)
        self.emit_event(
            "error",
            stage=stage,
            level="error",
            status="failed",
            message=message,
            error={
                "type": error_type,
                "message": message,
                "retryable": retryable,
            },
            data=data,
        )

    def activity(self, message: str) -> None:
        # Deprecated: activity.log не ведётся. Оставлено для совместимости вызовов.
        self.emit_event(
            "stage.progress",
            stage="system",
            message=message,
        )

    def emit_event(
        self,
        event_type: str,
        *,
        stage: str = "system",
        level: str = "info",
        status: str = "success",
        message: str = "",
        entity: dict[str, Any] | None = None,
        metrics: dict[str, Any] | None = None,
        error: dict[str, Any] | None = None,
        data: dict[str, Any] | None = None,
        research_id: int | None = None,
        run_id: str | None = None,
    ) -> None:
        if self.publisher is None:
            return
        try:
            self.publisher.emit(
                event_type,
                run_id=run_id or self.run_id,
                stage=stage,
                level=level,
                status=status,
                message=message,
                entity=entity,
                metrics=metrics,
                error=error,
                data=data,
                research_id=research_id,
            )
        except Exception as exc:
            self.write_error_file(f"telemetry emit failed ({event_type}): {exc}")

    def close(self) -> None:
        try:
            if self.publisher is not None:
                self.publisher.close()
        finally:
            for fh in (self.access_fh, self.error_fh):
                if not fh.closed:
                    fh.close()
