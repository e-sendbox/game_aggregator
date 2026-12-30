from __future__ import annotations

import asyncio
import json
import os
import subprocess
import sys
import threading
import time
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path

import yaml
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import HTMLResponse, JSONResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates
from sqlalchemy import func

from src.clients.kafka import KafkaClient, load_kafka_config
from src.clients.redis import RedisConfig
from src.models import Analysis, Comment, Game, GameParam, Letsplay, Platform, PlatformRelation, Research, ResearchesLetsplay
from src.services.consumer_service import ConsumerService
from src.services.events_service import EventsService
from src.services.run_registry import RunRegistry
from src.utils.scheduler import Scheduler
from web.auth import (
    AuthConfigProvider,
    BasicAuthCsrfMiddleware,
    csrf_token as make_csrf_token,
    validate_auth_config,
)
from web.context import WebContext

BASE_DIR = Path(__file__).resolve().parent
CONFIG_PATH = os.environ.get("CONFIG_PATH", "config.yaml")

_auth_settings_provider = AuthConfigProvider(lambda: CONFIG_PATH)


def _current_csrf_token() -> str:
    try:
        settings = _auth_settings_provider.get_settings()
    except Exception:
        return ""
    return make_csrf_token(settings)


class EventBroadcaster:
    """Рассылка событий SSE подписчикам (thread-safe: publish из фоновых потоков)."""

    def __init__(self) -> None:
        self._subscribers: list[asyncio.Queue] = []
        self._loop: asyncio.AbstractEventLoop | None = None

    def bind_loop(self, loop: asyncio.AbstractEventLoop) -> None:
        self._loop = loop

    def subscribe(self) -> asyncio.Queue:
        queue: asyncio.Queue = asyncio.Queue()
        self._subscribers.append(queue)
        return queue

    def unsubscribe(self, queue: asyncio.Queue) -> None:
        if queue in self._subscribers:
            self._subscribers.remove(queue)

    def publish(self, event: dict) -> None:
        if self._loop is None:
            return
        self._loop.call_soon_threadsafe(self._dispatch, event)

    def _dispatch(self, event: dict) -> None:
        for queue in list(self._subscribers):
            queue.put_nowait(event)


activity_broadcaster = EventBroadcaster()

_scheduler: Scheduler | None = None
_consumer_service: ConsumerService | None = None


def _write_runtime_error(message: str) -> None:
    ctx = _web_context
    if ctx is not None:
        try:
            ctx.rl.write_error_file(message)
            return
        except Exception:
            pass
    try:
        config = _load_config()
        log_dir = config.get("logging", {}).get("dir", "logs")
        error_path = Path(log_dir) / config.get("logging", {}).get("error_file", "error.log")
        error_path.parent.mkdir(parents=True, exist_ok=True)
        with error_path.open("a", encoding="utf-8") as fh:
            ts = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
            fh.write(f"{ts} ERROR {message}\n")
    except Exception:
        pass


def _on_activity_event(event: dict) -> None:
    consumer = _consumer_service
    line = consumer.format_line(event) if consumer is not None else ""
    activity_broadcaster.publish({"line": line, "event": event})


def _start_kafka_consumer(config: dict) -> None:
    global _consumer_service
    try:
        kafka_config = load_kafka_config(config)
    except Exception as exc:
        _write_runtime_error(f"kafka config error: {exc}")
        _consumer_service = None
        return
    if not kafka_config.enabled:
        return
    kafka_client = KafkaClient(kafka_config)
    events_service = EventsService(kafka_config.topics)
    kafka_client.check(timeout=kafka_config.startup_timeout)
    consumer = ConsumerService(
        kafka_config,
        kafka_client,
        events_service,
        on_event=_on_activity_event,
        error_callback=_write_runtime_error,
    )
    consumer.start()
    _consumer_service = consumer


def _stop_kafka_consumer() -> None:
    global _consumer_service
    if _consumer_service is not None:
        _consumer_service.stop()
        _consumer_service = None


def _activity_status(config: dict | None = None) -> dict:
    config = config if config is not None else _load_config()
    try:
        kafka_config = load_kafka_config(config)
    except Exception as exc:
        return {
            "enabled": True,
            "available": False,
            "message": "Брокер недоступен — телеметрия недоступна",
            "last_error": str(exc),
        }
    if not kafka_config.enabled:
        return {
            "enabled": False,
            "available": False,
            "message": "Брокер выключен — телеметрия недоступна",
        }
    consumer = _consumer_service
    snapshot = consumer.status_snapshot() if consumer is not None else {}
    available = bool(snapshot.get("available", False))
    return {
        "enabled": True,
        "available": available,
        "message": (
            "Live-лог через Kafka"
            if available
            else "Брокер недоступен — телеметрия недоступна"
        ),
        "last_error": snapshot.get("last_error"),
    }


@asynccontextmanager
async def lifespan(app: FastAPI):
    global _scheduler
    activity_broadcaster.bind_loop(asyncio.get_running_loop())
    config = _load_config()
    validate_auth_config(config)
    _start_kafka_consumer(config)
    schedule = config.get("schedule", {})
    if schedule.get("enabled", False):
        _scheduler = Scheduler(schedule.get("cron", "0 * * * *"), on_tick=_scheduled_run)
        _scheduler.start()
    yield
    if _scheduler is not None:
        _scheduler.stop()
    _stop_kafka_consumer()
    if _web_context is not None:
        _web_context.close()


app = FastAPI(title="Metacritic Research", lifespan=lifespan)
app.mount("/static", StaticFiles(directory=BASE_DIR / "static"), name="static")
templates = Jinja2Templates(directory=BASE_DIR / "templates")


@app.middleware("http")
async def no_cache_static(request: Request, call_next):
    """Запрещаем кэширование статики — браузер всегда тянет свежий app.js/style.css."""
    response = await call_next(request)
    if request.url.path.startswith("/static/"):
        response.headers["Cache-Control"] = "no-store"
    return response


def _static_ver() -> str:
    """Версия статики (mtime файлов) — браузер не кэширует старые app.js/style.css."""
    total = 0
    for name in ("static/css/style.css", "static/js/app.js"):
        try:
            total += (BASE_DIR / name).stat().st_mtime
        except OSError:
            pass
    return str(int(total))


templates.env.globals["static_ver"] = _static_ver
templates.env.globals["csrf_token"] = _current_csrf_token

_web_context: WebContext | None = None
_run_registry: RunRegistry | None = None


def _load_config() -> dict:
    with open(CONFIG_PATH, encoding="utf-8") as fh:
        return yaml.safe_load(fh)


def _get_run_registry() -> RunRegistry:
    global _run_registry
    if _run_registry is None:
        _run_registry = RunRegistry(RedisConfig.from_app_config(_load_config()))
    return _run_registry


def _save_config(config: dict) -> None:
    with open(CONFIG_PATH, "w", encoding="utf-8") as fh:
        yaml.safe_dump(config, fh, allow_unicode=True, sort_keys=False)


def _get_web_context() -> WebContext:
    global _web_context
    if _web_context is None:
        _web_context = WebContext(_load_config())
    return _web_context


def _score_class(score, score_type: str) -> str:
    """Класс цвета скора по ТИПУ (не по уровню): meta/user/platform; tbd если значения нет."""
    if score is None:
        return "score-tbd"
    return f"score-{score_type}"


def _game_card_data(game: Game, param: GameParam | None, platforms: list[str]) -> dict:
    """Собирает данные игры для карточки в списке."""
    release_date = None
    if param and param.release_date_list:
        release_date = param.release_date_list.strftime("%b %d, %Y")
    return {
        "id": game.id,
        "slug": game.slug,
        "title": game.title,
        "cover_url": game.cover_url,
        "platforms": platforms,
        "release_date": release_date,
        "metascore": param.all_critic_score if param else None,
        "userscore": param.all_user_score if param else None,
        "metascore_class": _score_class(param.all_critic_score if param else None, "meta"),
        "userscore_class": _score_class(param.all_user_score if param else None, "user"),
    }


@app.get("/", response_class=HTMLResponse)
def games_list(request: Request, platform: str | None = None, sort: str | None = None,
               search: str | None = None, ids: str | None = None, research: int | None = None,
               research_letsplay: int | None = None, unsuccess: int | None = None,
               ok: int | None = None, fail: int | None = None, page: int = 1):
    """Список игр с фильтрами через query-параметры (?ids=1,2,3 — похожие игры, ?research=<id> — игры ресерча)."""
    page_size = 48
    ctx = _get_web_context()
    with ctx.db.session() as session:
        games = session.query(Game).all()
        params = {p.game_id: p for p in session.query(GameParam).all()}
        rels = session.query(PlatformRelation).all()
        platforms_by_game: dict[int, list[str]] = {}
        platform_ids = {p.id: p.name for p in session.query(Platform).all()}
        for rel in rels:
            name = platform_ids.get(rel.platform_id)
            if name:
                platforms_by_game.setdefault(rel.game_id, []).append(name)

        cards = [_game_card_data(g, params.get(g.id), platforms_by_game.get(g.id, [])) for g in games]

        filter_name = "Все игры"
        if unsuccess is not None:
            r = session.get(Research, unsuccess)
            if r is not None:
                id_list = json.loads(r.unsuccess_ids or "[]")
                cards = [c for c in cards if c["id"] in id_list]
                filter_name = "Игры, обработанные с ошибкой, будут включены в следующий ресерч"
        elif research_letsplay is not None:
            rl = session.get(ResearchesLetsplay, research_letsplay)
            if rl is not None:
                id_list = json.loads(rl.game_ids)
                cards = [c for c in cards if c["id"] in id_list]
                filter_name = f"Обновленные летсплеи на {rl.started_at.strftime('%Y-%m-%d')}"
                if ok is not None or fail is not None:
                    ok_ids = set()
                    fail_ids = set()
                    lets = session.query(Letsplay).filter(Letsplay.game_id.in_(id_list)).all()
                    for lp in lets:
                        if lp.status == "success" and lp.summary:
                            ok_ids.add(lp.game_id)
                        elif lp.status.startswith("llm_"):
                            fail_ids.add(lp.game_id)
                    if ok is not None:
                        cards = [c for c in cards if c["id"] in ok_ids]
                        filter_name += ", успешные"
                    elif fail is not None:
                        cards = [c for c in cards if c["id"] in fail_ids]
                        filter_name += ", с ошибками"
        elif research is not None:
            r = session.get(Research, research)
            if r is not None:
                id_list = json.loads(r.new_in_research_ids)
                cards = [c for c in cards if c["id"] in id_list]
                filter_name = f"Новые игры на {r.started_at.strftime('%Y-%m-%d')}"
        elif ids:
            id_list = [int(x) for x in ids.split(",") if x.strip().isdigit()]
            cards = [c for c in cards if c["id"] in id_list]
            source = session.get(Game, id_list[0]) if id_list else None
            if source:
                filter_name = f"Похожие на {source.title} игры"
        if search:
            cards = [c for c in cards if search.lower() in c["title"].lower()]
        if platform:
            cards = [c for c in cards if platform in c["platforms"]]

        # Сортировки: ?sort=<name>_asc|desc (взаимоисключение — один параметр)
        sort_name = None
        sort_dir = None
        if sort:
            parts = sort.rsplit("_", 1)
            if len(parts) == 2 and parts[1] in ("asc", "desc"):
                sort_name, sort_dir = parts[0], parts[1]

        def _score_value(card: dict, key: str) -> float:
            value = card.get(key)
            try:
                return float(value)
            except (TypeError, ValueError):
                return -1.0

        if sort_name == "all_userscore":
            cards.sort(key=lambda c: _score_value(c, "userscore"), reverse=(sort_dir == "desc"))
        elif sort_name == "all_metascore":
            cards.sort(key=lambda c: _score_value(c, "metascore"), reverse=(sort_dir == "desc"))

        # Имя страницы: неявный фильтр + «, детализация» при явном фильтре
        if search or platform or sort:
            filter_name += ", детализация"

        # Пагинация: ?page=N (страницы по 48 карточек)
        total = len(cards)
        pages = max(1, (total + page_size - 1) // page_size)
        page = max(1, min(page, pages))
        start = (page - 1) * page_size
        cards = cards[start:start + page_size]

        all_platforms = sorted(platform_ids.values())
    return templates.TemplateResponse(
        request, "games_list.html",
        {"cards": cards, "all_platforms": all_platforms, "platform": platform, "sort": sort,
         "search": search, "filter_name": filter_name, "page": page, "pages": pages,
         "total": total},
    )


@app.get("/game/{game_id}", response_class=HTMLResponse)
def game_card(request: Request, game_id: int):
    """Карточка игры."""
    ctx = _get_web_context()
    with ctx.db.session() as session:
        game = session.get(Game, game_id)
        if game is None:
            raise HTTPException(status_code=404, detail="Game not found")
        param = session.query(GameParam).filter_by(game_id=game_id).first()
        rels = session.query(PlatformRelation).filter_by(game_id=game_id).all()
        platform_ids = {p.id: p.name for p in session.query(Platform).all()}
        platforms = [platform_ids.get(r.platform_id) for r in rels if r.platform_id in platform_ids]

        last_research_id = session.query(func.max(Analysis.research_id)).filter(
            Analysis.game_id == game_id
        ).scalar()
        analyses = session.query(Analysis).filter_by(game_id=game_id)
        if last_research_id is not None:
            analyses = analyses.filter_by(research_id=last_research_id)
        analyses = analyses.all()
        analyses_by_platform: dict[int, dict] = {}
        for a in analyses:
            analyses_by_platform.setdefault(a.platform_id, {})[a.type] = a.summary

        comments_count = session.query(Comment).filter_by(game_id=game_id).count()

        platform_scores = {}
        if param and param.platform_critic_score:
            try:
                platform_scores = json.loads(param.platform_critic_score)
            except json.JSONDecodeError:
                platform_scores = {}

        related_ids = []
        if param and param.related_games_id:
            try:
                related_ids = json.loads(param.related_games_id)
            except json.JSONDecodeError:
                related_ids = []

        platform_rows = []
        for pid in [r.platform_id for r in rels]:
            name = platform_ids.get(pid)
            if not name:
                continue
            platform_rows.append({
                "name": name,
                "metascore": platform_scores.get(name),
                "metascore_class": _score_class(platform_scores.get(name), "platform"),
                "critic_summary": analyses_by_platform.get(pid, {}).get("critic"),
                "user_summary": analyses_by_platform.get(pid, {}).get("user"),
            })

        letsplay = None
        if param and param.letsplay_id:
            letsplay = session.get(Letsplay, param.letsplay_id)

        metacritic_url = ctx.mc.game_url(game.slug)
        user_reviews_url = ctx.mc.review_url(game.slug, "user")
        critic_reviews_url = ctx.mc.review_url(game.slug, "critic")

    return templates.TemplateResponse(
        request, "game_card.html",
        {
            "game": game,
            "param": param,
            "platforms": platforms,
            "platform_rows": platform_rows,
            "comments_count": comments_count,
            "related_ids": related_ids,
            "letsplay": letsplay,
            "metacritic_url": metacritic_url,
            "user_reviews_url": user_reviews_url,
            "critic_reviews_url": critic_reviews_url,
            "metascore_class": _score_class(param.all_critic_score if param else None, "meta"),
            "userscore_class": _score_class(param.all_user_score if param else None, "user"),
        },
    )


@app.get("/settings", response_class=HTMLResponse)
def settings_page(request: Request):
    """Настройки: ресерч игр, ресерч летсплеев + логи (шаг 14)."""
    config = _load_config()
    research = config.get("research", {})
    analyze = config.get("analyze", {})
    letsplay = config.get("letsplay", {})
    return templates.TemplateResponse(
        request, "settings.html",
        {
            "days_back": research.get("days_back", 1),
            "analyze_limit": analyze.get("limit", 100),
            "letsplay_months": max(1, round((letsplay.get("max_age_days", 30) or 30) / 30)),
        },
    )


@app.get("/api/auth/csrf")
def api_auth_csrf():
    """CSRF-токен для изменяющих запросов (доступен только после Basic Auth)."""
    try:
        settings = _auth_settings_provider.get_settings()
    except Exception as exc:
        raise HTTPException(status_code=503, detail="Authentication configuration error") from exc
    return JSONResponse(
        {"csrf_token": make_csrf_token(settings)},
        headers={"Cache-Control": "no-store"},
    )


@app.get("/api/settings")
def api_settings():
    """Текущие настройки из конфига (для попапов)."""
    config = _load_config()
    return JSONResponse({
        "days_back": config.get("research", {}).get("days_back", 1),
        "last_research_at": _get_last_research_at(),
    })


@app.post("/api/settings")
def api_save_settings(payload: dict):
    """Сохраняет настройки ресерчей; LLM-ключ и модель не трогает."""
    days_back = int(payload.get("days_back") or 1)
    analyze_limit = int(payload.get("analyze_limit") or 100)
    letsplay_months = int(payload.get("letsplay_months") or 1)

    config = _load_config()
    config.setdefault("research", {})["days_back"] = days_back
    config.setdefault("analyze", {})["limit"] = analyze_limit
    config.setdefault("letsplay", {})["max_age_days"] = letsplay_months * 30
    _save_config(config)

    return JSONResponse({"status": "ok", "message": "Настройки сохранены"})


def _get_last_research_at() -> str | None:
    """Дата и время последнего сегодняшнего ресерча (UTC), если есть."""
    ctx = _get_web_context()
    today = datetime.now(timezone.utc).date()
    with ctx.db.session() as session:
        research = session.query(Research).order_by(Research.started_at.desc()).first()
        if research is not None and research.started_at.date() == today:
            return research.started_at.strftime("%Y-%m-%d %H:%M")
    return None


@app.get("/api/logs")
def api_logs(limit: int = 50):
    """Последние строки логов (polling раз в 3 сек)."""
    config = _load_config()
    log_dir = config.get("logging", {}).get("dir", "logs")
    access_path = Path(log_dir) / config.get("logging", {}).get("access_file", "access.log")
    error_path = Path(log_dir) / config.get("logging", {}).get("error_file", "error.log")

    def tail(path: Path, n: int) -> list[str]:
        if not path.exists():
            return []
        lines = path.read_text(encoding="utf-8", errors="replace").splitlines()
        return lines[-n:]

    return JSONResponse({
        "access": tail(access_path, limit),
        "error": tail(error_path, limit),
    })


@app.get("/api/activity")
def api_activity(limit: int = 200):
    """Буфер live-лога из Kafka и статус телеметрии."""
    config = _load_config()
    status = _activity_status(config)
    consumer = _consumer_service
    lines = consumer.snapshot_lines(limit) if consumer is not None else []
    return JSONResponse({"activity": lines, "status": status})


@app.get("/api/activity/stream")
async def api_activity_stream():
    """SSE: живые activity-события из Kafka."""
    queue = activity_broadcaster.subscribe()

    async def event_stream():
        try:
            while True:
                try:
                    event = await asyncio.wait_for(queue.get(), timeout=15)
                    yield f"data: {json.dumps(event)}\n\n"
                except asyncio.TimeoutError:
                    yield ": heartbeat\n\n"
        finally:
            activity_broadcaster.unsubscribe(queue)

    return StreamingResponse(event_stream(), media_type="text/event-stream")


@app.get("/api/bell")
def api_bell():
    """Индикатор: количество непросмотренных ЗАВЕРШЁННЫХ ресерчей (ended_at IS NOT NULL, people_processed=false)."""
    ctx = _get_web_context()
    with ctx.db.session() as session:
        count = session.query(Research).filter(
            Research.ended_at.isnot(None),
            Research.people_processed.is_(False),
        ).count()
    return JSONResponse({"count": count})


@app.get("/api/bell-letsplay")
def api_bell_letsplay():
    """Индикатор: количество непросмотренных researches_letsplay (people_processed=false)."""
    ctx = _get_web_context()
    with ctx.db.session() as session:
        count = session.query(ResearchesLetsplay).filter(ResearchesLetsplay.people_processed.is_(False)).count()
    return JSONResponse({"count": count})


@app.get("/api/researches-letsplay")
def api_researches_letsplay():
    """Список researches_letsplay (обратный порядок: от настоящего к прошлому)."""
    ctx = _get_web_context()
    with ctx.db.session() as session:
        rows = session.query(ResearchesLetsplay).order_by(ResearchesLetsplay.id.desc()).all()
        result = []
        for r in rows:
            game_ids = json.loads(r.game_ids)
            ok_count = 0
            fail_count = 0
            if game_ids:
                lets = session.query(Letsplay).filter(Letsplay.game_id.in_(game_ids)).all()
                for lp in lets:
                    if lp.status == "success" and lp.summary:
                        ok_count += 1
                    elif lp.status.startswith("llm_"):
                        fail_count += 1
            result.append({
                "id": r.id,
                "started_at": r.started_at.strftime("%Y-%m-%d %H:%M"),
                "game_count": len(game_ids),
                "ok_count": ok_count,
                "fail_count": fail_count,
                "people_processed": bool(r.people_processed),
            })
        return JSONResponse(result)


@app.post("/api/researches-letsplay/{research_id}/processed")
def api_research_letsplay_processed(research_id: int):
    """Отметить researches_letsplay обработанным (people_processed=true)."""
    ctx = _get_web_context()
    with ctx.db.session() as session:
        research = session.get(ResearchesLetsplay, research_id)
        if research is None:
            raise HTTPException(status_code=404, detail="Research not found")
        research.people_processed = True
        session.commit()
    return JSONResponse({"status": "ok"})


@app.get("/api/researches")
def api_researches():
    """Список ЗАВЕРШЁННЫХ ресерчей (ended_at IS NOT NULL, обратный порядок: от настоящего к прошлому)."""
    ctx = _get_web_context()
    with ctx.db.session() as session:
        rows = session.query(Research).filter(Research.ended_at.isnot(None)).order_by(Research.id.desc()).all()
        return JSONResponse([
            {
                "id": r.id,
                "started_at": r.started_at.strftime("%Y-%m-%d %H:%M"),
                "new_count": len(json.loads(r.new_in_research_ids)),
                "unsuccess_count": len(json.loads(r.unsuccess_ids or "[]")),
                "people_processed": bool(r.people_processed),
            }
            for r in rows
        ])


@app.post("/api/researches/{research_id}/processed")
def api_research_processed(research_id: int):
    """Отметить ресерч обработанным (people_processed=true)."""
    ctx = _get_web_context()
    with ctx.db.session() as session:
        research = session.get(Research, research_id)
        if research is None:
            raise HTTPException(status_code=404, detail="Research not found")
        research.people_processed = True
        session.commit()
    return JSONResponse({"status": "ok"})


def _build_worker_command(
    run_type: str,
    trigger: str,
    *,
    reset: bool = False,
    game_ids: list[int] | None = None,
) -> list[str]:
    command = [
        sys.executable,
        "-m",
        "research_worker",
        "--type",
        run_type,
        "--trigger",
        trigger,
    ]
    if run_type == "research" and reset:
        command.append("--reset")
    if run_type == "letsplay":
        command.extend(["--game-ids", json.dumps(game_ids or [])])
    return command


def _stop_process(proc: subprocess.Popen) -> None:
    try:
        proc.terminate()
    except Exception:
        pass
    try:
        proc.wait(timeout=5)
    except Exception:
        try:
            proc.kill()
        except Exception:
            pass
        try:
            proc.wait(timeout=5)
        except Exception:
            pass


def _reap_process(proc: subprocess.Popen) -> None:
    try:
        proc.wait()
    except Exception:
        pass


def _start_worker(
    run_type: str,
    trigger: str,
    *,
    reset: bool = False,
    game_ids: list[int] | None = None,
) -> tuple[bool, dict | None]:
    """Запускает воркер, если в Redis нет активной записи research:run."""
    registry = _get_run_registry()
    active = registry.get_active()
    if active is not None:
        return False, active
    claimed = registry.claim(run_type)
    if claimed is None:
        return False, registry.get_active()
    command = _build_worker_command(
        run_type,
        trigger,
        reset=reset,
        game_ids=game_ids,
    )
    try:
        proc = subprocess.Popen(command)
    except Exception:
        try:
            registry.delete(claimed.get("pid"), run_type=run_type)
        except Exception:
            pass
        raise
    try:
        record = registry.set_pid(proc.pid, run_type)
    except Exception:
        _stop_process(proc)
        for pid in (claimed.get("pid"), proc.pid):
            try:
                registry.delete(pid, run_type=run_type)
            except Exception:
                pass
        raise
    exit_code = proc.poll()
    if exit_code is not None:
        try:
            registry.delete(proc.pid, run_type=run_type)
        except Exception:
            pass
        raise RuntimeError(
            f"research_worker exited before PID registration (code={exit_code})"
        )
    threading.Thread(target=_reap_process, args=(proc,), daemon=True).start()
    return True, record


@app.post("/api/run")
def api_run(payload: dict | None = None):
    """Принудительный запуск ресерча; reset=true — перед обычным запуском обнулить день."""
    payload = payload or {}
    reset = bool(payload.get("reset", False))
    try:
        started, record = _start_worker("research", "принудительно", reset=reset)
    except Exception as exc:
        _write_runtime_error(f"api/run start failed: {exc}")
        return JSONResponse({}, status_code=500)
    if not started:
        return JSONResponse({}, status_code=409)
    return JSONResponse({"pid": record["pid"], "type": record["type"]})


@app.get("/api/run/active")
def api_run_active():
    """Текущая активная запись research:run для блокировки кнопок по expires_at."""
    now = time.time()
    record = _get_run_registry().get_active(now=now)
    if record is None:
        return JSONResponse({
            "pid": None,
            "type": None,
            "expires_at": None,
            "now": now,
        })
    return JSONResponse({
        "pid": record.get("pid"),
        "type": record.get("type"),
        "expires_at": record.get("expires_at"),
        "now": now,
    })


def _scheduled_run() -> None:
    """Запуск ресерча по расписанию (шаг 15). Факт попытки — в access.log; пропуск — по активной записи Redis."""
    try:
        ctx = _get_web_context()
    except Exception as exc:
        _write_runtime_error(f"schedule context init failed: {exc}")
        return
    try:
        started, record = _start_worker("research", "по расписанию")
    except Exception as exc:
        ctx.rl.error(f"schedule run failed: {exc}")
        return
    if not started:
        active = record or {}
        pid = active.get("pid")
        run_type = active.get("type")
        message = f"schedule skip: active pid={pid} type={run_type}"
        ctx.rl.info(message)
        ctx.rl.emit_event(
            "run.skipped",
            stage="web",
            message=message,
            data={"reason": "active", "pid": pid, "type": run_type},
        )
        return
    ctx.rl.info("schedule run: started")
    cron = _load_config().get("schedule", {}).get("cron", "")
    ctx.rl.emit_event(
        "run.scheduled",
        stage="web",
        message="schedule run: started",
        data={"cron": cron},
    )


@app.get("/api/llm/check")
def api_llm_check():
    """Проверка соединения с LLM и эмбеддингами без изменения конфига."""
    ctx = _get_web_context()
    llm_ok, llm_error = ctx.llm.ping_detailed()
    embedding_ok, embedding_error = ctx.embedding.ping_detailed()
    checks = [
        {"name": f"LLM: {ctx.llm.model}", "ok": llm_ok, "message": llm_error},
        {"name": f"Embeddings: {ctx.embedding.model}", "ok": embedding_ok, "message": embedding_error},
    ]
    status = "ok" if llm_ok and embedding_ok else "error"
    message = "Все соединения доступны" if status == "ok" else "Есть ошибки подключения"
    return JSONResponse(
        {"status": status, "message": message, "checks": checks},
        headers={"Cache-Control": "no-store"},
    )


@app.get("/api/games")
def api_games():
    """Список всех игр (id, title), отсортированы по имени."""
    ctx = _get_web_context()
    with ctx.db.session() as session:
        rows = session.query(Game).order_by(Game.title).all()
        return JSONResponse([{"id": g.id, "title": g.title} for g in rows])


@app.get("/api/research-games")
def api_research_games():
    """Игры последнего ресерча (new_in_research_ids): id, title."""
    ctx = _get_web_context()
    with ctx.db.session() as session:
        research = session.query(Research).order_by(Research.id.desc()).first()
        if research is None:
            return JSONResponse({"games": [], "message": "Ресерчей нет"})
        game_ids = json.loads(research.new_in_research_ids)
        if not game_ids:
            return JSONResponse({"games": [], "message": "0 игр в последнем ресерче"})
        games = session.query(Game).filter(Game.id.in_(game_ids)).all()
        return JSONResponse({"games": [{"id": g.id, "title": g.title} for g in games]})


def _parse_letsplay_game_ids(payload: dict | None) -> list[int] | None:
    raw = (payload or {}).get("game_ids")
    if not isinstance(raw, list) or not raw:
        return None
    game_ids: list[int] = []
    for item in raw:
        if isinstance(item, bool):
            return None
        if isinstance(item, int):
            value = item
        elif isinstance(item, str) and item.isdigit():
            value = int(item)
        else:
            return None
        if value <= 0:
            return None
        if value not in game_ids:
            game_ids.append(value)
    return game_ids or None


@app.post("/api/letsplay/run")
def api_letsplay_run(payload: dict | None = None):
    """Запуск поиска летсплеев для выбранных игр в отдельном процессе."""
    game_ids = _parse_letsplay_game_ids(payload)
    if game_ids is None:
        return JSONResponse(
            {"message": "Не выбрано ни одной игры"},
            status_code=400,
        )
    try:
        started, record = _start_worker(
            "letsplay",
            "принудительно",
            game_ids=game_ids,
        )
    except Exception as exc:
        _write_runtime_error(f"api/letsplay/run start failed: {exc}")
        return JSONResponse({}, status_code=500)
    if not started:
        return JSONResponse({}, status_code=409)
    return JSONResponse({"pid": record["pid"], "type": record["type"]})


# Регистрируем последним: Starlette вставляет middleware в начало user_middleware,
# поэтому auth становится внешним для статики, /docs, /openapi.json, API и SSE.
app.add_middleware(BasicAuthCsrfMiddleware, settings_provider=_auth_settings_provider)
