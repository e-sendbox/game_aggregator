from __future__ import annotations

import json
import time
from datetime import date, datetime, timezone

from sqlalchemy.orm import Session

from src.clients.kafka import KafkaClient, load_kafka_config
from src.clients.llm_client import create_embedding_client, create_llm_client
from src.clients.metacritic import MetacriticClient
from src.clients.playwright_client import PlaywrightClient
from src.clients.redis import RedisConfig, RedisStreamClient
from src.clients.ytdlp import YtDlpClient
from src.db import Database
from src.models import Research
from src.services.collect.collect_registration_service import CollectRegistrationService
from src.services.collect.collect_worker_service import CollectWorkerService
from src.services.events_service import EventsService
from src.services.publisher_service import PublisherService
from src.services.researcher_service import ResearcherService
from src.utils.logger import RunLogger


class SiteResearcher:
    ACTIVITY_DIVIDER = "=" * 50

    def __init__(self, config: dict) -> None:
        self.config = config
        self.db = Database(config["db"]["url"])
        self.kafka_config = load_kafka_config(config)
        self.kafka_client = KafkaClient(self.kafka_config)
        self.events = EventsService(self.kafka_config.topics)
        self.rl = RunLogger(
            config["logging"]["dir"],
            config["logging"]["access_file"],
            config["logging"]["error_file"],
        )
        self.publisher = PublisherService(
            self.kafka_config,
            self.kafka_client,
            self.events,
            error_callback=self.rl.write_error_file,
        )
        self.rl.attach_publisher(self.publisher)
        if self.kafka_config.enabled:
            self.kafka_client.check(timeout=self.kafka_config.startup_timeout)
        self.mc = MetacriticClient(config, self.rl)
        self.pw = PlaywrightClient(config, self.rl)
        self.llm = create_llm_client(config, self.rl)
        self.embedding = create_embedding_client(config, self.rl)
        self.ytdlp = YtDlpClient(config, self.rl)
        self.redis = RedisStreamClient(RedisConfig.from_app_config(config))
        self.collect_registration = CollectRegistrationService(self.db)
        self.collect_worker = CollectWorkerService(
            self.redis,
            self.collect_registration,
        )
        self.service = ResearcherService(
            config,
            self.db,
            self.mc,
            self.rl,
            self.pw,
            self.llm,
            self.ytdlp,
            redis_client=self.redis,
        )

    @staticmethod
    def _duration_ms(started: float) -> float:
        return round((time.monotonic() - started) * 1000, 2)

    def reset_today_researches(self, today: date | None = None) -> int:
        """Удаляет ресерчи за сегодняшний день (UTC) и публикует событие сброса."""
        day = today or datetime.now(timezone.utc).date()
        with self.db.session() as session:
            deleted = self.db.delete_today_researches(session, day)
        self.rl.info(f"reset_today_researches: deleted_today_researches={deleted}")
        self.rl.emit_event(
            "run.reset",
            stage="web",
            message=f"Обнуление дня: удалено ресерчей {deleted}",
            metrics={"deleted_researches": deleted},
            data={"kind": "reset"},
        )
        return deleted

    def collect_new_games(
        self,
        run_id: str,
        today: date,
        started_at: datetime,
        days_back: int | None = None,
    ) -> dict:
        """Сбор новых игр и регистрация в SQLite без enrich/comments/analyze."""
        if days_back is None:
            days_back = self.config["research"].get("days_back", 1)
        collect_started = time.monotonic()
        self.rl.emit_event(
            "stage.started",
            stage="collect",
            message="Начался сбор игр",
            data={"kind": "new_games"},
            run_id=run_id,
        )
        summary = self.service.collect_to_redis(
            run_id,
            today,
            days_back=days_back,
        )
        self.rl.emit_event(
            "stage.finished",
            stage="collect",
            message="Сбор игр завершён",
            metrics={
                "duration_ms": self._duration_ms(collect_started),
                "total_found": summary["total_found"],
                "pages": summary["pages"],
                "parse_errors_total": summary["parse_errors_total"],
            },
            run_id=run_id,
        )
        self.rl.info(
            f"research_new_game collect finished: run_id={run_id} "
            f"pages={summary['pages']} total_found={summary['total_found']} "
            f"parse_errors_total={summary['parse_errors_total']} "
            f"elapsed={(datetime.now(timezone.utc) - started_at).total_seconds():.1f}s"
        )
        worker_result = self.collect_worker.process(
            run_id,
            today=today,
            started_at=started_at,
        )
        research_id = int(worker_result["research_id"])
        self.rl.info(
            f"research_new_game worker processed: run_id={run_id} "
            f"research_id={research_id} pages={worker_result['pages']} "
            f"total_found={worker_result['total_found']} "
            f"parse_errors_total={worker_result['parse_errors_total']}"
        )
        with self.db.session() as session:
            research = session.get(Research, research_id)
            if research is None:
                raise RuntimeError(
                    f"research not found after registration: {research_id}"
                )
            new_in_db_ids = json.loads(research.new_in_db_ids)
        self.rl.info(
            f"research_new_game registered: run_id={run_id} "
            f"research_id={research_id} new_in_db={len(new_in_db_ids)}"
        )
        return {
            "summary": summary,
            "worker_result": worker_result,
            "research_id": research_id,
            "new_in_db_ids": new_in_db_ids,
        }

    def update_games(self, research_id: int, game_ids: list[int]) -> None:
        """Обновляет данные существующих игр без comments/analyze/finalize."""
        self.service.fill_game_params(
            game_ids,
            research_id,
            activity_template=(
                "обновлены данные игры {title} "
                "[скоры, дата релиза, ссылки на похожие игры и карточку игры]"
            ),
        )

    def collect_comments_for(self, game_ids: list[int], research_id: int) -> int:
        """Собирает комментарии только для переданных игр."""
        return self.service.collect_comments(game_ids, research_id)

    def analyze_comments_for(self, game_ids: list[int], research_id: int) -> tuple[int, int]:
        """Анализирует комментарии только для переданных игр."""
        return self.service.analyze_comments(game_ids, research_id)

    def research_new_game(self, trigger: str = "принудительно") -> None:
        started_at = datetime.now(timezone.utc)
        today = started_at.date()
        run_started = time.monotonic()
        self.rl.start_run()
        run_id = self.rl.run_id
        self.rl.info("research_new_game started")
        start_message = (
            f"ЗАПУЩЕН РЕСЕРЧ ОПУБЛИКОВАННЫХ ИГР, "
            f"{started_at.strftime('%Y-%m-%d %H:%M:%S')} ({trigger})"
        )
        self.rl.emit_event(
            "run.started",
            stage="system",
            message=start_message,
            data={"kind": "new_games", "trigger": trigger},
            run_id=run_id,
        )
        try:
            days_back = self.config["research"].get("days_back", 1)
            collected = self.collect_new_games(
                run_id,
                today,
                started_at,
                days_back=days_back,
            )
            research_id = collected["research_id"]
            new_in_db_ids = collected["new_in_db_ids"]
            new_games = self.service.load_games_for_enrichment(new_in_db_ids)
            self.service.enrich_game_cards(
                new_games,
                research_id,
                activity_template=(
                    "добавлена игра {title} [обложка, название, разработчик, описание, "
                    "определены платформы, скоры, дата релиза, ссылки на похожие игры и карточку игры]"
                ),
            )
            self.rl.info(
                f"research_new_game enrich finished: research_id={research_id} "
                f"games={len(new_in_db_ids)} "
                f"elapsed={(datetime.now(timezone.utc) - started_at).total_seconds():.1f}s"
            )
            new_comments = self.collect_comments_for(new_in_db_ids, research_id)
            processed, errors = self.analyze_comments_for(
                new_in_db_ids,
                research_id,
            )
            elapsed = (datetime.now(timezone.utc) - started_at).total_seconds()
            self.rl.info(
                f"research_new_game finished: research_id={research_id} "
                f"new_in_db={len(new_in_db_ids)} new_comments={new_comments} "
                f"batches={processed} errors={errors} elapsed={elapsed:.1f}s"
            )
        except Exception as exc:
            self.rl.emit_event(
                "run.failed",
                stage="system",
                level="error",
                status="failed",
                message=f"research_new_game failed: {exc}",
                error={"type": type(exc).__name__, "message": str(exc), "retryable": False},
                metrics={"duration_ms": self._duration_ms(run_started)},
                run_id=run_id,
            )
            self.rl.error(f"research_new_game failed: {exc}")
            raise

    def research_upd_game(self, trigger: str = "принудительно", research_id: int | None = None) -> None:
        """Шаг 2: перечитывание скоров для игр, которые уже были в БД (new_in_research_ids − new_in_db_ids)."""
        started_at = datetime.now(timezone.utc)
        run_started = time.monotonic()
        self.rl.start_run()
        self.rl.info("research_upd_game started")
        start_message = (
            f"ЗАПУЩЕН РЕСЕРЧ ОБНОВЛЕНИЯ ИГР, "
            f"{started_at.strftime('%Y-%m-%d %H:%M:%S')} ({trigger})"
        )
        self.rl.emit_event(
            "run.started",
            stage="system",
            message=start_message,
            data={"kind": "update_games", "trigger": trigger},
        )
        active_research_id: int | None = None
        try:
            with self.db.session() as session:
                if research_id is not None:
                    research = session.get(Research, research_id)
                    if research is None:
                        raise RuntimeError(f"research not found: {research_id}")
                else:
                    research = self.db.get_last_research(session)
                if research is None:
                    self.rl.info("research_upd_game: no researches yet, nothing to do")
                    self.rl.emit_event(
                        "run.finished",
                        stage="system",
                        status="skipped",
                        message="research_upd_game: no researches yet, nothing to do",
                        metrics={"duration_ms": self._duration_ms(run_started)},
                    )
                    return
                active_research_id = research.id
                new_in_research_ids = json.loads(research.new_in_research_ids)
                new_in_db_ids = json.loads(research.new_in_db_ids)
                rest_ids = [i for i in new_in_research_ids if i not in new_in_db_ids]
            enrich_started = time.monotonic()
            self.rl.emit_event(
                "stage.started",
                stage="enrich",
                message="Начался обход обновлений игр",
                research_id=active_research_id,
            )
            self.update_games(active_research_id, rest_ids)
            self.rl.emit_event(
                "stage.finished",
                stage="enrich",
                message="Обновление данных игр завершено",
                metrics={
                    "duration_ms": self._duration_ms(enrich_started),
                    "games": len(rest_ids),
                },
                research_id=active_research_id,
            )
            comments_started = time.monotonic()
            self.rl.emit_event(
                "stage.started",
                stage="comments",
                message="Начался сбор комментариев",
                research_id=active_research_id,
            )
            new_comments = self.collect_comments_for(rest_ids, active_research_id)
            self.rl.emit_event(
                "stage.finished",
                stage="comments",
                message="Сбор комментариев завершён",
                metrics={
                    "duration_ms": self._duration_ms(comments_started),
                    "new_comments": new_comments,
                },
                research_id=active_research_id,
            )
            analyze_started = time.monotonic()
            self.rl.emit_event(
                "stage.started",
                stage="analyze",
                message="Начался анализ комментариев",
                research_id=active_research_id,
            )
            processed, errors = self.analyze_comments_for(rest_ids, active_research_id)
            self.rl.emit_event(
                "stage.finished",
                stage="analyze",
                message="Анализ комментариев завершён",
                metrics={
                    "duration_ms": self._duration_ms(analyze_started),
                    "batches": processed,
                    "errors": errors,
                },
                research_id=active_research_id,
            )
            unsuccess = self.service.finalize_research(active_research_id)
            with self.db.session() as session:
                row = session.get(Research, active_research_id)
                if row is not None:
                    row.ended_at = datetime.now(timezone.utc)
                    session.commit()
            elapsed = (datetime.now(timezone.utc) - started_at).total_seconds()
            self.rl.info(
                f"research_upd_game finished: research_id={active_research_id} scores_rest={len(rest_ids)} "
                f"new_comments={new_comments} batches={processed} errors={errors} "
                f"unsuccess={len(unsuccess)} elapsed={elapsed:.1f}s"
            )
            self.rl.emit_event(
                "run.finished",
                stage="system",
                message=(
                    f"ПРОЦЕСС РЕСЕРЧА ОБНОВЛЕНИЯ ИГР, ЗАПУЩЕННЫЙ "
                    f"{trigger.upper()}, ЗАВЕРШЕН\n{self.ACTIVITY_DIVIDER}"
                ),
                metrics={
                    "duration_ms": self._duration_ms(run_started),
                    "scores_rest": len(rest_ids),
                    "new_comments": new_comments,
                    "batches": processed,
                    "errors": errors,
                    "unsuccess": len(unsuccess),
                },
                research_id=active_research_id,
            )
        except Exception as exc:
            self.rl.emit_event(
                "run.failed",
                stage="system",
                level="error",
                status="failed",
                message=f"research_upd_game failed: {exc}",
                error={"type": type(exc).__name__, "message": str(exc), "retryable": False},
                metrics={"duration_ms": self._duration_ms(run_started)},
                research_id=active_research_id,
            )
            self.rl.error(f"research_upd_game failed: {exc}")
            raise

    def research_letsplay(self, game_ids: list[int] | None = None, trigger: str = "принудительно") -> None:
        """Шаг 11: поиск летсплеев на YouTube и резюмирование субтитров через LLM."""
        started_at = datetime.now(timezone.utc)
        run_started = time.monotonic()
        self.rl.start_run()
        self.rl.info("research_letsplay started")
        start_message = (
            f"ЗАПУЩЕН РЕСЕРЧ ЛЕТСПЛЕЕВ, "
            f"{started_at.strftime('%Y-%m-%d %H:%M:%S')} ({trigger})"
        )
        self.rl.emit_event(
            "run.started",
            stage="system",
            message=start_message,
            data={"kind": "letsplay", "trigger": trigger},
        )
        research_id: int | None = None
        try:
            with self.db.session() as session:
                research = self.db.get_last_research(session)
                if research is None:
                    self.rl.info("research_letsplay: no researches yet, nothing to do")
                    self.rl.emit_event(
                        "run.finished",
                        stage="system",
                        status="skipped",
                        message="research_letsplay: no researches yet, nothing to do",
                        metrics={"duration_ms": self._duration_ms(run_started)},
                    )
                    return
                research_id = research.id
                if game_ids is None:
                    game_ids = json.loads(research.new_in_research_ids)
                elif game_ids:
                    self.db.save_research_letsplay(session, game_ids)
            if not game_ids:
                self.rl.info("research_letsplay: пустой массив игр, ничего не делаем")
                self.rl.emit_event(
                    "run.finished",
                    stage="system",
                    status="skipped",
                    message="research_letsplay: пустой массив игр, ничего не делаем",
                    metrics={"duration_ms": self._duration_ms(run_started)},
                    research_id=research_id,
                )
                return
            search_started = time.monotonic()
            self.rl.emit_event(
                "stage.started",
                stage="letsplay",
                message="Начался поиск летсплеев",
                data={"phase": "search"},
                research_id=research_id,
            )
            found, errors = self.service.find_letsplays(game_ids, research_id)
            elapsed = (datetime.now(timezone.utc) - started_at).total_seconds()
            self.rl.info(
                f"letsplay search finished: games={len(game_ids)} found={found} errors={errors} "
                f"elapsed={elapsed:.1f}s"
            )
            self.rl.emit_event(
                "stage.finished",
                stage="letsplay",
                message="Поиск летсплеев завершён",
                metrics={
                    "duration_ms": self._duration_ms(search_started),
                    "games": len(game_ids),
                    "found": found,
                    "errors": errors,
                },
                data={"phase": "search"},
                research_id=research_id,
            )
            summary_started = time.monotonic()
            self.rl.emit_event(
                "stage.started",
                stage="letsplay",
                message="Началось резюмирование летсплеев",
                data={"phase": "summary"},
                research_id=research_id,
            )
            processed, sum_errors = self.service.summarize_letsplays(
                game_ids, research_id=research_id
            )
            elapsed = (datetime.now(timezone.utc) - started_at).total_seconds()
            self.rl.info(
                f"letsplay summary finished: processed={processed} errors={sum_errors} "
                f"elapsed={elapsed:.1f}s"
            )
            self.rl.emit_event(
                "stage.finished",
                stage="letsplay",
                message="Резюмирование летсплеев завершено",
                metrics={
                    "duration_ms": self._duration_ms(summary_started),
                    "processed": processed,
                    "errors": sum_errors,
                },
                data={"phase": "summary"},
                research_id=research_id,
            )
            self.rl.emit_event(
                "run.finished",
                stage="system",
                message=(
                    f"ПРОЦЕСС РЕСЕРЧА ЛЕТСПЛЕЕВ, ЗАПУЩЕННЫЙ "
                    f"{trigger.upper()}, ЗАВЕРШЕН\n{self.ACTIVITY_DIVIDER}"
                ),
                metrics={
                    "duration_ms": self._duration_ms(run_started),
                    "games": len(game_ids),
                    "found": found,
                    "search_errors": errors,
                    "processed": processed,
                    "summary_errors": sum_errors,
                },
                research_id=research_id,
            )
        except Exception as exc:
            self.rl.emit_event(
                "run.failed",
                stage="system",
                level="error",
                status="failed",
                message=f"research_letsplay failed: {exc}",
                error={"type": type(exc).__name__, "message": str(exc), "retryable": False},
                metrics={"duration_ms": self._duration_ms(run_started)},
                research_id=research_id,
            )
            self.rl.error(f"research_letsplay failed: {exc}")
            raise
