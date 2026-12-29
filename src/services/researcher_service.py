from __future__ import annotations

import asyncio
import hashlib
import json
import re
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from typing import Any, Iterator

from sqlalchemy.orm import Session

from src.db import Database
from src.models import Analysis, Comment, Game, GameParam, Letsplay, Platform, PlatformRelation, Research
from src.services.parser_service import ParsedGame, ParserService


@dataclass
class CollectPage:
    source: str
    page: int
    games: list[ParsedGame]
    error: str | None = None
    fatal: bool = False
    parse_errors: list[dict[str, Any]] = field(default_factory=list)


class ResearcherService:
    def __init__(
        self,
        config: dict,
        db: Database,
        mc,
        rl,
        pw,
        llm,
        ytdlp,
        *,
        redis_client: Any | None = None,
    ) -> None:
        self.config = config
        self.db = db
        self.mc = mc
        self.rl = rl
        self.pw = pw
        self.llm = llm
        self.ytdlp = ytdlp
        self.redis = redis_client
        self.parser = ParserService()
        self.last_page = 0
        self._write_lock = threading.Lock()

    def _emit(self, event_type: str, **kwargs) -> None:
        emitter = getattr(self.rl, "emit_event", None)
        if not callable(emitter):
            return
        try:
            emitter(event_type, **kwargs)
        except Exception:
            pass

    @staticmethod
    def _duration_ms(started: float) -> float:
        return round((time.monotonic() - started) * 1000, 2)

    @staticmethod
    def _error_payload(exc: BaseException) -> dict:
        return {
            "type": type(exc).__name__,
            "message": str(exc),
            "retryable": False,
        }

    @staticmethod
    def _utc_now() -> str:
        return (
            datetime.now(timezone.utc)
            .isoformat(timespec="milliseconds")
            .replace("+00:00", "Z")
        )

    @staticmethod
    def _game_payload(game: ParsedGame) -> dict[str, Any]:
        release_date = game.release_date_list
        return {
            "slug": game.slug,
            "title": game.title,
            "url": game.url,
            "release_date_list": (
                release_date.isoformat() if release_date is not None else None
            ),
            "cover_url": game.cover_url,
            "description": game.description,
        }

    def iter_collect_pages(
        self,
        today: date,
        days_back: int = 1,
    ) -> Iterator[CollectPage]:
        """Постраничный обход Metacritic без накопления всего пула в памяти."""
        list_url = self.config["research"]["list_url"]
        max_pages = self.config["research"]["max_pages"]
        window_start = today - timedelta(days=days_back - 1)
        base_url = self.mc.base_url
        home_url = f"{base_url}/game/"

        self._emit(
            "stage.progress",
            stage="collect",
            message="Начался обход New Release Games",
            data={"source": "carousel"},
        )
        carousel_errors: list[dict[str, Any]] = []
        try:
            home_html = self.mc.get_slow(home_url)
            carousel = self.parser.parse_new_releases(
                home_html,
                base_url,
                parse_errors=carousel_errors,
            )
        except Exception as exc:
            self.rl.error(f"collect new releases carousel failed: {exc}")
            yield CollectPage(
                source="carousel",
                page=0,
                games=[],
                error=str(exc),
                parse_errors=carousel_errors,
            )
        else:
            self.rl.info(f"new releases carousel: found={len(carousel)}")
            yield CollectPage(
                source="carousel",
                page=0,
                games=carousel,
                parse_errors=carousel_errors,
            )

        window_label = self._window_label(days_back)
        self._emit(
            "stage.progress",
            stage="collect",
            message=f"Начался обход ALL Games, выпущенных {window_label}",
            data={"source": "listing", "days_back": days_back},
        )
        page = 1
        while page <= max_pages:
            url = list_url if page == 1 else f"{list_url}?page={page}"
            parse_errors: list[dict[str, Any]] = []
            try:
                html = self.mc.get_slow(url)
                games = self.parser.parse_listing(
                    html,
                    base_url,
                    parse_errors=parse_errors,
                )
                window_games = [
                    g
                    for g in games
                    if g.release_date_list is not None
                    and window_start <= g.release_date_list <= today
                ]
            except Exception as exc:
                message = f"collect listing page={page} failed: {exc}"
                self.rl.error(message)
                raise RuntimeError(
                    f"collect failed at page {page}: {exc}"
                ) from exc
            if any(
                item.get("scope") == "page"
                and item.get("reason") == "cards_not_found"
                for item in parse_errors
            ):
                message = f"collect listing page={page}: cards_not_found"
                self.rl.error(message)
                yield CollectPage(
                    source="listing",
                    page=page,
                    games=[],
                    error="cards_not_found",
                    fatal=True,
                    parse_errors=parse_errors,
                )
                return
            self.rl.info(
                f"page={page} url={url} found_in_window={len(window_games)}"
            )
            yield CollectPage(
                source="listing",
                page=page,
                games=window_games,
                parse_errors=parse_errors,
            )
            if not window_games:
                break
            page += 1

    def collect_to_redis(
        self,
        run_id: str,
        today: date,
        days_back: int = 1,
    ) -> dict[str, Any]:
        if self.redis is None:
            raise RuntimeError("redis client is not configured")
        pages_sent = 0
        total_found = 0
        parse_errors_total = 0
        last_page = 0
        for page in self.iter_collect_pages(today, days_back):
            collected_at = self._utc_now()
            page_parse_errors = list(page.parse_errors)
            parse_errors_total += len(page_parse_errors)
            payload = [self._game_payload(game) for game in page.games]
            if page.fatal:
                error = page.error or "collect failed"
                self.redis.publish_page(
                    run_id=run_id,
                    source=page.source,
                    page=page.page,
                    games=[],
                    collected_at=collected_at,
                    error=error,
                    parse_errors=page_parse_errors,
                )
                raise RuntimeError(
                    f"collect failed at page {page.page}: {error}"
                )
            self.redis.publish_page(
                run_id=run_id,
                source=page.source,
                page=page.page,
                games=payload,
                collected_at=collected_at,
                error=page.error,
                parse_errors=page_parse_errors,
            )
            pages_sent += 1
            total_found += len(payload)
            if page.source == "listing":
                last_page = page.page
            if page.source == "carousel":
                self._emit(
                    "stage.progress",
                    stage="collect",
                    message=f"New Release Games: найдено {len(payload)}",
                    data={"source": "carousel", "page": page.page},
                    metrics={
                        "found": len(payload),
                        "parse_errors": len(page_parse_errors),
                    },
                )
            else:
                self._emit(
                    "stage.progress",
                    stage="collect",
                    message=(
                        f"Обход листинга: страница {page.page}, "
                        f"найдено {len(payload)}"
                    ),
                    data={"source": "listing", "page": page.page},
                    metrics={
                        "found_in_window": len(payload),
                        "total": total_found,
                        "parse_errors": len(page_parse_errors),
                    },
                )
            if page.error is not None:
                self.rl.error(
                    f"collect page source={page.source} "
                    f"page={page.page} error={page.error}"
                )
            if page_parse_errors:
                reasons = ", ".join(
                    sorted(
                        {
                            str(item.get("reason", "?"))
                            for item in page_parse_errors
                        }
                    )
                )
                self.rl.error(
                    f"collect parse errors source={page.source} "
                    f"page={page.page} count={len(page_parse_errors)} "
                    f"reasons={reasons}"
                )
            for game in payload:
                self._emit(
                    "game.discovered",
                    stage="collect",
                    message=f"найдена игра {game['title']}",
                    entity={
                        "game_slug": game["slug"],
                        "game_title": game["title"],
                    },
                )
        self.last_page = last_page
        return {
            "run_id": run_id,
            "pages": pages_sent,
            "total_found": total_found,
            "parse_errors_total": parse_errors_total,
            "last_page": last_page,
        }

    def load_games_for_enrichment(self, game_ids: list[int]) -> list[ParsedGame]:
        if not game_ids:
            return []
        with self.db.session() as session:
            rows = session.query(Game).filter(Game.id.in_(game_ids)).all()
        by_id = {int(row.id): row for row in rows}
        missing = [game_id for game_id in game_ids if game_id not in by_id]
        if missing:
            raise RuntimeError(
                f"games not found for enrichment: {missing}"
            )
        result: list[ParsedGame] = []
        for game_id in game_ids:
            row = by_id[game_id]
            game = ParsedGame(
                slug=row.slug,
                title=row.title,
                url=row.url,
                release_date_list=None,
                cover_url=row.cover_url,
                description=row.description,
            )
            game.db_id = int(row.id)
            result.append(game)
        return result

    def _window_label(self, days_back: int) -> str:
        """Человекочитаемая подпись окна выборки: 1 = за сегодня, 2 = со вчера, 3 = с позавчера."""
        return {1: "за сегодня", 2: "со вчера", 3: "с позавчера"}.get(days_back, "за окно")

    def enrich_game_cards(self, games: list[ParsedGame], research_id: int,
                          activity_template: str | None = None) -> dict[int, list[str]]:
        """Единый проход по карточкам новых игр: один GET на карточку, из одного html —
        developer/description → games и скоры/платформы/дата/видео → game_param;
        связи платформ пишутся по ходу (шаг 3, правка 2026-08-18)."""
        platforms_by_game: dict[int, list[str]] = {}
        pause = self.config["http"]["pause_between_requests"]
        with self.db.session() as session:
            catalog = self.db.get_all_platforms(session)
        for game in games:
            started = time.monotonic()
            try:
                html = self.mc.get_slow(self.mc.game_url(game.slug))
                extra = self.parser.parse_game_page(html)
                data = self.parser.parse_game_scores(html)
                with self.db.session() as session:
                    row = session.get(Game, game.db_id)
                    if row is not None:
                        if row.developer is None and extra.get("developer"):
                            row.developer = extra["developer"]
                        if row.description is None and extra.get("description"):
                            row.description = extra["description"]
                    self.save_game_param(session, game.db_id, research_id, data)
                self.save_platform_relations(game.db_id, catalog, data.get("platforms", []))
                platforms_by_game[game.db_id] = data.get("platforms", [])
                message = (
                    activity_template.format(title=game.title)
                    if activity_template
                    else f"добавлена игра {game.title}"
                )
                self._emit(
                    "game.added",
                    stage="enrich",
                    message=message,
                    entity={"game_slug": game.slug, "game_title": game.title},
                    metrics={"duration_ms": self._duration_ms(started)},
                    data={
                        "platforms": data.get("platforms", []),
                        "metascore": data.get("all_critic_score"),
                        "userscore": data.get("all_user_score"),
                        "has_video": bool(data.get("video_url")),
                    },
                    research_id=research_id,
                )
            except Exception as exc:
                self.rl.error(f"enrich {game.slug}: {exc}")
                self._emit(
                    "game.failed",
                    stage="enrich",
                    level="error",
                    status="failed",
                    message=f"ошибка обогащения игры {game.title}: {exc}",
                    entity={"game_slug": game.slug, "game_title": game.title},
                    error=self._error_payload(exc),
                    data={"slug": game.slug},
                    metrics={"duration_ms": self._duration_ms(started)},
                    research_id=research_id,
                )
            time.sleep(pause)
        return platforms_by_game

    def fill_game_params(self, game_ids: list[int], research_id: int,
                         activity_template: str | None = None) -> dict[int, list[str]]:
        platforms_by_game: dict[int, list[str]] = {}
        if not game_ids:
            return platforms_by_game
        with self.db.session() as session:
            slugs = self.db.get_game_slugs(session, game_ids)
            titles = self.db.get_game_titles(session, game_ids)
            catalog = self.db.get_all_platforms(session)
        pause = self.config["http"]["pause_between_requests"]
        updated = 0
        for game_id, slug in slugs.items():
            started = time.monotonic()
            title = titles.get(game_id, "?")
            try:
                html = self.mc.get_slow(self.mc.game_url(slug))
                data = self.parser.parse_game_scores(html)
                with self.db.session() as session:
                    self.save_game_param(session, game_id, research_id, data)
                self.save_platform_relations(game_id, catalog, data.get("platforms", []))
                platforms_by_game[game_id] = data.get("platforms", [])
                updated += 1
                self.rl.info(f"fill_game_params: game_id={game_id} updated")
                message = (
                    activity_template.format(title=title)
                    if activity_template
                    else f"обновлены данные игры {title}"
                )
                self._emit(
                    "game.updated",
                    stage="enrich",
                    message=message,
                    entity={"game_slug": slug, "game_title": title},
                    metrics={"duration_ms": self._duration_ms(started)},
                    data={"platforms": data.get("platforms", [])},
                    research_id=research_id,
                )
            except Exception as exc:
                self.rl.error(f"fill_game_params game_id={game_id}: {exc}")
                self._emit(
                    "game.failed",
                    stage="enrich",
                    level="error",
                    status="failed",
                    message=f"ошибка обновления игры {title}: {exc}",
                    entity={"game_slug": slug, "game_title": title},
                    error=self._error_payload(exc),
                    data={"game_id": game_id, "slug": slug},
                    metrics={"duration_ms": self._duration_ms(started)},
                    research_id=research_id,
                )
            time.sleep(pause)
        self.rl.info(
            f"fill_game_params finished: research_id={research_id} games={len(slugs)} updated={updated}"
        )
        return platforms_by_game

    def check_platforms_missing(self, catalog: dict[str, int], names: list[str]) -> list[str]:
        """Шаг 3: имена платформ, которых НЕТ в справочнике (только сверка, ничего не пишет)."""
        return [n for n in names if n not in catalog]

    def save_platform_relations(self, game_id: int, catalog: dict[str, int], names: list[str]) -> None:
        """Шаг 3 (правка 2026-08-18): пишет связи платформ по ходу обхода карточки.
        Пополняет справочник platform (и catalog), затем INSERT недостающих связей."""
        if not names:
            return
        missing = self.check_platforms_missing(catalog, names)
        with self._write_lock:
            with self.db.session() as session:
                for name in missing:
                    platform = Platform(name=name)
                    session.add(platform)
                    session.flush()
                    catalog[name] = platform.id
                platform_ids = [catalog[name] for name in names]
                known = self.db.get_existing_relations(session, game_id, platform_ids)
                new_relations = [pid for pid in platform_ids if pid not in known]
                for pid in new_relations:
                    session.add(PlatformRelation(game_id=game_id, platform_id=pid))
                session.commit()
        self.rl.info(
            f"platform_relation: game_id={game_id} before={names} "
            f"after=created {len(new_relations)} of {len(names)} (already {len(known)})"
        )

    def save_game_param(self, session: Session, game_id: int, research_id: int, data: dict) -> None:
        param = self.db.get_game_param(session, game_id)
        values = dict(
            research_id=research_id,
            update_date=datetime.now(timezone.utc),
            release_date_list=data.get("release_date_list"),
            video_url=data.get("video_url"),
            all_user_score=data.get("all_user_score"),
            all_critic_score=data.get("all_critic_score"),
            platform_critic_score=data.get("platform_critic_score"),
            related_games_id=self._resolve_related(session, data.get("related_slugs", [])),
        )
        if param is None:
            session.add(GameParam(game_id=game_id, **values))
        else:
            for key, value in values.items():
                setattr(param, key, value)
        session.commit()

    def _resolve_related(self, session: Session, slugs: list[str]) -> str | None:
        ids = self.db.get_game_ids_by_slugs(session, slugs)
        related_ids = [ids[slug] for slug in slugs if slug in ids]
        return json.dumps(related_ids) if related_ids else None

    def collect_comments(self, game_ids: list[int], research_id: int) -> int:
        with self.db.session() as session:
            slugs = self.db.get_game_slugs(session, game_ids)
            titles = self.db.get_game_titles(session, game_ids)
            platform_names = set()
            for game_id in game_ids:
                rels = session.query(PlatformRelation).filter_by(game_id=game_id).all()
                for rel in rels:
                    platform = session.get(Platform, rel.platform_id)
                    if platform:
                        platform_names.add(platform.name)
            platform_ids = self.db.get_platform_ids_by_names(session, list(platform_names))
        limit = self.config["comments"]["limit"]
        total_new = 0
        for game_id in game_ids:
            slug = slugs.get(game_id)
            if slug is None:
                continue
            title = titles.get(game_id, slug)
            for review_type in ("user", "critic"):
                url = self.mc.review_url(slug, review_type)
                label = "игроков" if review_type == "user" else "критиков"
                started = time.monotonic()
                type_total = 0
                type_new = 0
                type_errors = 0
                entity = {"game_slug": slug, "game_title": title}
                self._emit(
                    "comments.collection_started",
                    stage="comments",
                    message=f"Начался сбор комментариев {label} для игры {title}",
                    entity=entity,
                    data={"review_type": review_type, "url": url},
                    research_id=research_id,
                )
                try:
                    options = asyncio.run(self.pw.get_platform_options(url))
                except Exception as exc:
                    type_errors += 1
                    self.rl.error(f"collect_comments game={slug} type={review_type} options: {exc}")
                    self._save_comment_error(research_id, game_id, review_type, exc)
                    self._emit(
                        "comments.collection_failed",
                        stage="comments",
                        level="error",
                        status="failed",
                        message=(
                            f"не удалось получить платформы для комментариев {label} "
                            f"игры {title}: {exc}"
                        ),
                        entity=entity,
                        data={"review_type": review_type, "url": url},
                        error=self._error_payload(exc),
                        research_id=research_id,
                    )
                    continue
                options = [o for o in options if o in platform_ids]
                for platform_name in options:
                    platform_id = platform_ids.get(platform_name)
                    if platform_id is None:
                        self.rl.error(f"!!! PLATFORM NOT FOUND: game={slug} type={review_type} platform={platform_name}")
                        self._emit(
                            "platform.not_found",
                            stage="comments",
                            level="warning",
                            status="failed",
                            message=(
                                f"платформа {platform_name} отсутствует в справочнике "
                                f"для игры {title} ({review_type})"
                            ),
                            entity=entity,
                            data={
                                "game_slug": slug,
                                "review_type": review_type,
                                "platform": platform_name,
                            },
                            research_id=research_id,
                        )
                        continue
                    self._emit(
                        "comments.collection_started",
                        stage="comments",
                        message=(
                            f"Сбор комментариев {label} для {title}, "
                            f"платформа {platform_name}"
                        ),
                        entity=entity,
                        data={
                            "review_type": review_type,
                            "platform": platform_name,
                            "url": url,
                        },
                        research_id=research_id,
                    )
                    try:
                        html = asyncio.run(self.pw.get_reviews(url, platform_name, limit))
                        reviews = self.parser.parse_review_cards(html)
                        new_count = self._save_new_comments(game_id, review_type, platform_id, reviews)
                        total_new += new_count
                        type_total += len(reviews)
                        type_new += new_count
                        self.rl.info(
                            f"collect_comments: game={slug} platform={platform_name} type={review_type} "
                            f"total={len(reviews)} new={new_count}"
                        )
                        self._emit(
                            "comments.collected",
                            stage="comments",
                            message=(
                                f"Собраны комментарии {label} для {title}, "
                                f"платформа {platform_name}: всего {len(reviews)}, новых {new_count}"
                            ),
                            entity=entity,
                            data={
                                "review_type": review_type,
                                "platform": platform_name,
                            },
                            metrics={"total": len(reviews), "new": new_count},
                            research_id=research_id,
                        )
                    except Exception as exc:
                        type_errors += 1
                        self.rl.error(f"collect_comments game={slug} platform={platform_name} type={review_type}: {exc}")
                        self._save_comment_error(research_id, game_id, review_type, exc, platform_id)
                        self._emit(
                            "comments.collection_failed",
                            stage="comments",
                            level="error",
                            status="failed",
                            message=(
                                f"playwright упал с ошибкой, комментарии {label} для игры "
                                f"{title} платформы {platform_name} не вычитались: {exc}"
                            ),
                            entity=entity,
                            data={
                                "review_type": review_type,
                                "platform": platform_name,
                            },
                            error=self._error_payload(exc),
                            research_id=research_id,
                        )
                self._emit(
                    "comments.collection_finished",
                    stage="comments",
                    message=(
                        f"Найдено {type_total} комментариев {label} для {len(options)} платформ "
                        f"на игру {title}"
                    ),
                    entity=entity,
                    data={"review_type": review_type},
                    metrics={
                        "platforms": len(options),
                        "total": type_total,
                        "new": type_new,
                        "errors": type_errors,
                        "duration_ms": self._duration_ms(started),
                    },
                    research_id=research_id,
                )
        return total_new

    def _save_comment_error(self, research_id: int, game_id: int, review_type: str, exc: Exception,
                            platform_id: int | None = None) -> None:
        """Фиксирует падение Playwright в analyses с маской CommentError: (шаг 16)."""
        if platform_id is None:
            with self.db.session() as session:
                rel = session.query(PlatformRelation).filter_by(game_id=game_id).first()
                platform_id = rel.platform_id if rel else 0
        self.save_analysis(research_id, game_id, review_type, platform_id, f"CommentError: {exc}")

    def _save_new_comments(self, game_id: int, review_type: str, platform_id: int, reviews: list[dict]) -> int:
        new_count = 0
        with self.db.session() as session:
            hashes = [hashlib.md5(r["quote"].encode("utf-8")).hexdigest() for r in reviews]
            existing = self.db.get_existing_quote_hashes(session, game_id, review_type, hashes)
            seen = set(existing)
            for review, quote_hash in zip(reviews, hashes):
                if quote_hash in seen:
                    continue
                seen.add(quote_hash)
                parsed_date = None
                if review["date"]:
                    try:
                        parsed_date = datetime.strptime(review["date"], "%b %d, %Y").date()
                    except ValueError:
                        parsed_date = None
                session.add(
                    Comment(
                        game_id=game_id,
                        type=review_type,
                        platform_id=platform_id,
                        author=review["author"],
                        publication=review["publication"],
                        date=parsed_date,
                        quote=review["quote"],
                        quote_hash=quote_hash,
                        text=None,
                        review_url=review["review_url"],
                        add_date=datetime.now(timezone.utc),
                        llm_processed=None,
                    )
                )
                new_count += 1
            session.commit()
        return new_count

    def analyze_comments(self, game_ids: list[int], research_id: int) -> tuple[int, int]:
        limit = self.config["analyze"]["limit"]
        workers = self.config["analyze"]["workers"]
        prompt_name = self.config["analyze"]["prompt"]
        run_started = time.monotonic()
        with self.db.session() as session:
            comments = self.db.get_comments_for_analysis(session, game_ids, limit)
            titles = self.db.get_game_titles(session, game_ids)
            slugs = self.db.get_game_slugs(session, game_ids)
            descriptions = self.db.get_game_descriptions(session, game_ids)
            platform_ids_by_game: dict[int, list[int]] = {}
            for game_id in game_ids:
                rels = session.query(PlatformRelation).filter_by(game_id=game_id).all()
                platform_ids_by_game[game_id] = [rel.platform_id for rel in rels]
        batches: dict[tuple[int, str, int], list[Comment]] = {}
        for game_id in game_ids:
            for review_type in ("user", "critic"):
                for platform_id in platform_ids_by_game.get(game_id, []):
                    batches[(game_id, review_type, platform_id)] = []
        for comment in comments:
            key = (comment.game_id, comment.type, comment.platform_id)
            if key in batches:
                batches[key].append(comment)
        with self.db.session() as session:
            existing = self.db.get_existing_analysis_keys(session, research_id, list(batches.keys()))
        batches = {key: value for key, value in batches.items() if key not in existing}
        errors = 0
        processed = 0
        empty_batches = 0

        def process_batch(key: tuple[int, str, int], batch: list[Comment]) -> None:
            nonlocal errors, processed, empty_batches
            game_id, review_type, platform_id = key
            batch_started = time.monotonic()
            title = titles.get(game_id, "?")
            slug = slugs.get(game_id, "")
            platform_name = self._platform_name(platform_id)
            entity = {"game_slug": slug, "game_title": title}
            data = {"review_type": review_type, "platform": platform_name}
            if not batch:
                # пустой батч сохраняем в analyses, но в activity не пишем
                self.save_analysis(research_id, game_id, review_type, platform_id, "Комментариев не найдено")
                processed += 1
                empty_batches += 1
                self._emit(
                    "analysis.finished",
                    stage="analyze",
                    status="empty",
                    message="",
                    entity=entity,
                    data=data,
                    metrics={
                        "comments_count": 0,
                        "summary_len": 0,
                        "duration_ms": self._duration_ms(batch_started),
                    },
                    research_id=research_id,
                )
                return
            self._emit(
                "analysis.started",
                stage="analyze",
                message=(
                    f"Начался анализ комментариев для игры {title}, "
                    f"платформа {platform_name}"
                ),
                entity=entity,
                data=data,
                metrics={"comments_count": len(batch)},
                research_id=research_id,
            )
            comments_text = "\n".join(f"{c.author}: {c.quote}" for c in batch)
            llm_error: Exception | None = None
            try:
                summary = self.llm.summarize(
                    prompt_name,
                    titles.get(game_id, ""),
                    descriptions.get(game_id, ""),
                    comments_text,
                )
            except Exception as exc:
                llm_error = exc
                summary = f"LLMError: {exc}"
                errors += 1
                self.rl.error(f"analyze game_id={game_id} type={review_type} platform_id={platform_id}: {exc}")
            self.save_analysis(research_id, game_id, review_type, platform_id, summary)
            processed += 1
            label = "игроков" if review_type == "user" else "критиков"
            self._emit(
                "analysis.finished",
                stage="analyze",
                level="error" if llm_error is not None else "info",
                status="failed" if llm_error is not None else "success",
                message=(
                    f"суммаризированны комментарии {label} для игры {title}, "
                    f"платформы {platform_name}"
                ),
                entity=entity,
                data=data,
                metrics={
                    "comments_count": len(batch),
                    "summary_len": len(summary),
                    "duration_ms": self._duration_ms(batch_started),
                },
                error=self._error_payload(llm_error) if llm_error is not None else None,
                research_id=research_id,
            )

        with ThreadPoolExecutor(max_workers=workers) as executor:
            futures = [executor.submit(process_batch, key, batch) for key, batch in batches.items()]
            for future in futures:
                future.result()
        self._emit(
            "analysis.run_finished",
            stage="analyze",
            message="Анализ комментариев завершён",
            metrics={
                "batches": len(batches),
                "empty": empty_batches,
                "errors": errors,
                "duration_ms": self._duration_ms(run_started),
            },
            research_id=research_id,
        )
        return processed, errors

    def _platform_name(self, platform_id: int) -> str:
        with self.db.session() as session:
            platform = session.get(Platform, platform_id)
            return platform.name if platform else "?"

    def save_analysis(self, research_id: int, game_id: int, review_type: str, platform_id: int, summary: str) -> None:
        with self._write_lock:
            with self.db.session() as session:
                session.add(
                    Analysis(
                        research_id=research_id,
                        game_id=game_id,
                        type=review_type,
                        platform_id=platform_id,
                        started_at=datetime.now(timezone.utc),
                        summary=summary,
                    )
                )
                session.commit()

    def compute_unsuccess_ids(self, research_id: int) -> list[int]:
        """Шаг 16: id игр ресерча, обработанных не до конца (не добавлены/не обновлены/не суммаризированы/ошибки)."""
        with self.db.session() as session:
            research = session.get(Research, research_id)
            if research is None:
                return []
            pool = set(json.loads(research.new_in_research_ids))
            if not pool:
                return []
            with_params = {p.game_id for p in session.query(GameParam).filter_by(research_id=research_id).all()}
            analyzed = {a.game_id for a in session.query(Analysis).filter_by(research_id=research_id).all()}
            error_rows = session.query(Analysis.game_id).filter(
                Analysis.research_id == research_id,
                Analysis.summary.like("LLMError:%"),
            ).all()
            comment_error_rows = session.query(Analysis.game_id).filter(
                Analysis.research_id == research_id,
                Analysis.summary.like("CommentError:%"),
            ).all()
        unsuccess = set()
        unsuccess |= pool - with_params          # не добавлены/не обновлены (нет game_param)
        unsuccess |= pool - analyzed             # не суммаризированы (нет analyses)
        unsuccess |= {g for g, in error_rows}    # ошибки суммаризации
        unsuccess |= {g for g, in comment_error_rows}  # ошибки сбора комментов
        return sorted(unsuccess)

    def finalize_research(self, research_id: int) -> list[int]:
        """Шаг 16: вычитает ошибочные игры из пула и day_game_ids, фиксирует их в unsuccess_ids, возвращает список."""
        unsuccess = self.compute_unsuccess_ids(research_id)
        with self.db.session() as session:
            research = session.get(Research, research_id)
            if research is None:
                return []
            pool = json.loads(research.new_in_research_ids)
            day = json.loads(research.day_game_ids)
            new_pool = [i for i in pool if i not in unsuccess]
            new_day = [i for i in day if i not in unsuccess]
            old_unsuccess = json.loads(research.unsuccess_ids or "[]")
            research.new_in_research_ids = json.dumps(new_pool)
            research.day_game_ids = json.dumps(new_day)
            research.unsuccess_ids = json.dumps(sorted(set(old_unsuccess) | set(unsuccess)))
            session.commit()
        return unsuccess

    def find_letsplays(self, game_ids: list[int], research_id: int) -> tuple[int, int]:
        """Шаг 11.1: поиск летсплея для каждой игры, проверка, субтитры → letsplays."""
        search_limit = self.config["letsplay"]["search_limit"]
        max_age_days = self.config["letsplay"]["max_age_days"]
        pause = self.config["letsplay"].get("pause_between_requests", 0)
        with self.db.session() as session:
            titles = self.db.get_game_titles(session, game_ids)
            slugs = self.db.get_game_slugs(session, game_ids)
        found = 0
        errors = 0
        for index, game_id in enumerate(game_ids):
            if index > 0 and pause:
                time.sleep(pause)
            title = titles.get(game_id, "")
            slug = slugs.get(game_id, "")
            started = time.monotonic()
            entity = {"game_slug": slug, "game_title": title, "game_id": game_id}

            def emit_search(status: str, message: str, *, data: dict | None = None, error: dict | None = None) -> None:
                self._emit(
                    "letsplay.search_finished",
                    stage="letsplay",
                    level="error" if status == "failed" else "info",
                    status=status,
                    message=message,
                    entity=entity,
                    data=data or {},
                    error=error,
                    metrics={"duration_ms": self._duration_ms(started)},
                    research_id=research_id,
                )

            try:
                query = self.llm.summarize("letsplay_search.txt", title, "", "")
                query = query.strip().strip('"').strip("'")
                if not query:
                    raise RuntimeError("LLM вернула пустой поисковый запрос")
                videos = self.ytdlp.search(query, search_limit)
                if not videos:
                    raise RuntimeError("yt-dlp не нашёл роликов")
                cutoff = (datetime.now(timezone.utc) - timedelta(days=max_age_days)).date()
                fresh = []
                for v in videos:
                    if v["upload_date"]:
                        try:
                            d = datetime.strptime(v["upload_date"], "%Y%m%d").date()
                            if d >= cutoff:
                                fresh.append(v)
                        except ValueError:
                            continue
                if not fresh:
                    raise RuntimeError("нет свежих роликов (старше окна)")
                videos_text = "\n".join(
                    f"{v['video_id']}|{v['title']}|{v['channel']}|{v['views']}|{v['upload_date']}"
                    for v in fresh
                )
                picked_id = self.llm.summarize("letsplay_pick.txt", title, "", videos_text,
                                                   extra={"videos": videos_text})
                picked_id = picked_id.strip().strip('"').strip("'")
                m = re.search(r"[A-Za-z0-9_-]{11}", picked_id)
                if m:
                    picked_id = m.group(0)
                picked = next((v for v in fresh if v["video_id"] == picked_id), None)
                if picked is None:
                    self._save_letsplay(game_id, research_id, {"video_id": "none", "title": title,
                                                               "channel": "", "views": None,
                                                               "upload_date": None, "url": ""},
                                        status=f"llm_lye_find: LLM выбрала несуществующий id: {picked_id}")
                    errors += 1
                    self.rl.info(f"letsplay game={title} status=llm_lye_find")
                    message = (
                        f"результат поиска ролика для игры {title} неуспешен, "
                        f"LLM выбрала несуществующий id: {picked_id}"
                    )
                    emit_search(
                        "failed",
                        message,
                        data={"reason": "llm_invalid_video_id", "picked_video_id": picked_id},
                        error={
                            "type": "llm_invalid_video_id",
                            "message": message,
                            "retryable": False,
                        },
                    )
                    continue
                actual = self.ytdlp.get_video(picked["video_id"])
                mismatches = []
                if actual["title"] != picked["title"]:
                    mismatches.append(f"title: llm={picked['title']!r} actual={actual['title']!r}")
                if actual["channel"] != picked["channel"]:
                    mismatches.append(f"channel: llm={picked['channel']!r} actual={actual['channel']!r}")
                # просмотры растут в реальном времени — допуск 10%
                if actual["views"] is not None and picked["views"] is not None:
                    if abs(actual["views"] - picked["views"]) > max(1, picked["views"] * 0.1):
                        mismatches.append(f"views: llm={picked['views']} actual={actual['views']}")
                if mismatches:
                    self._save_letsplay(game_id, research_id, picked,
                                        status="llm_lye_find: " + "; ".join(mismatches))
                    errors += 1
                    self.rl.info(f"letsplay game={title} status=llm_lye_find")
                    message = (
                        f"результат поиска ролика для игры {title} неуспешен, "
                        f"{'; '.join(mismatches)}"
                    )
                    emit_search(
                        "failed",
                        message,
                        data={"video_url": picked.get("url", "")},
                        error={
                            "type": "video_mismatch",
                            "message": "; ".join(mismatches),
                            "retryable": False,
                        },
                    )
                    continue
                transcript = self.ytdlp.get_transcript(picked["video_id"])
                self._save_letsplay(game_id, research_id, picked, status="success", transcript=transcript)
                found += 1
                self.rl.info(f"letsplay game={title} status=success url={picked['url']}")
                emit_search(
                    "success",
                    f"результат поиска ролика для игры {title} успешен, {picked['url']}",
                    data={
                        "video_url": picked.get("url", ""),
                        "video_title": picked.get("title", ""),
                        "channel": picked.get("channel", ""),
                        "views": picked.get("views"),
                        "upload_date": picked.get("upload_date"),
                    },
                )
            except Exception as exc:
                self._save_letsplay(game_id, research_id, {"video_id": "none", "title": title,
                                                           "channel": "", "views": None,
                                                           "upload_date": None,
                                                           "url": ""}, status=f"llm_not_find: {exc}")
                errors += 1
                self.rl.error(f"letsplay game={title}: {exc}")
                message = f"результат поиска ролика для игры {title} неуспешен, {exc}"
                emit_search(
                    "failed",
                    message,
                    data={"reason": "llm_not_find"},
                    error=self._error_payload(exc),
                )
        return found, errors

    def _save_letsplay(self, game_id: int, research_id: int, video: dict, status: str,
                       summary: str | None = None, transcript: str | None = None) -> None:
        with self.db.session() as session:
            if video["video_id"] != "none":
                existing = self.db.get_letsplay_by_video_id(session, video["video_id"])
                if existing is not None:
                    return
            letsplay = Letsplay(
                game_id=game_id,
                research_id=research_id,
                video_id=video["video_id"],
                title=video["title"],
                channel=video["channel"],
                views=video["views"],
                upload_date=datetime.strptime(video["upload_date"], "%Y%m%d").date()
                if video["upload_date"] else None,
                transcript=transcript,
                summary=summary,
                video_url=video["url"],
                status=status,
                created_at=datetime.now(timezone.utc),
            )
            session.add(letsplay)
            session.flush()
            param = self.db.get_game_param(session, game_id)
            if param is not None:
                param.letsplay_id = letsplay.id
            session.commit()

    def summarize_letsplays(
        self, game_ids: list[int], research_id: int | None = None
    ) -> tuple[int, int]:
        """Шаг 11.2: резюмирование субтитров через LLM."""
        min_len = self.config["letsplay"]["summary_min_len"]
        with self.db.session() as session:
            letsplays = self.db.get_letsplays_without_summary(session, game_ids)
            titles = self.db.get_game_titles(session, game_ids)
            slugs = self.db.get_game_slugs(session, game_ids)
        processed = 0
        errors = 0
        for letsplay in letsplays:
            started = time.monotonic()
            title = titles.get(letsplay.game_id, "?")
            slug = slugs.get(letsplay.game_id, "")
            entity = {"game_slug": slug, "game_title": title, "game_id": letsplay.game_id}
            event_research_id = (
                research_id if research_id is not None else letsplay.research_id
            )
            event_error = None
            event_status = "success"
            try:
                if not letsplay.transcript:
                    raise RuntimeError("нет субтитров")
                summary = self.llm.summarize("letsplay_summary.txt", title,
                                                "", letsplay.transcript,
                                                extra={"transcript": letsplay.transcript})
                if len(summary) < min_len:
                    raise RuntimeError(f"резюме короче {min_len} символов")
                status = "success"
                message = f"заключение об игре {title} на основе летсплея готово"
            except Exception as exc:
                summary = None
                status = f"llm_rezume_error: {exc}"
                errors += 1
                event_status = "failed"
                event_error = self._error_payload(exc)
                self.rl.error(f"letsplay summary id={letsplay.id}: {exc}")
                message = (
                    f"заключение об игре {title} на основе летсплея не готово, {exc}"
                )
            with self.db.session() as session:
                row = session.get(Letsplay, letsplay.id)
                if row is not None:
                    row.summary = summary
                    row.status = status
                    session.commit()
            self._emit(
                "letsplay.summary_finished",
                stage="letsplay",
                level="error" if event_status == "failed" else "info",
                status=event_status,
                message=message,
                entity=entity,
                data={"video_url": letsplay.video_url or ""},
                metrics={
                    "summary_len": len(summary) if summary else 0,
                    "duration_ms": self._duration_ms(started),
                },
                error=event_error,
                research_id=event_research_id,
            )
            processed += 1
        return processed, errors
