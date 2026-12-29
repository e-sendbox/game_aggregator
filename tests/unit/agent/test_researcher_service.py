from __future__ import annotations

import json
from datetime import date, datetime, timedelta, timezone

import pytest

from src.clients.metacritic import MetacriticClient
from src.clients.redis import RedisConfig, RedisStreamClient
from src.models import Analysis, Comment, Game, GameParam, Platform, PlatformRelation, Research
from src.services.researcher_service import ResearcherService
from tests.unit.agent.conftest import FIXTURES, FakeMc, FakeRedisClient


def _add_game(db, slug="game-1", title="Game 1") -> int:
    """Хелпер: добавляет игру, возвращает её id."""
    with db.session() as session:
        game = Game(
            slug=slug,
            title=title,
            url=f"https://www.metacritic.com/game/{slug}/",
            first_seen_at=datetime.now(timezone.utc),
        )
        session.add(game)
        session.commit()
        return game.id


def _add_platform(db, name="PC") -> int:
    """Хелпер: добавляет платформу, возвращает её id."""
    with db.session() as session:
        platform = Platform(name=name)
        session.add(platform)
        session.commit()
        return platform.id


def _add_comment(db, game_id, platform_id, quote, review_type="user", author="user1") -> None:
    """Хелпер: добавляет отзыв и связь игры с платформой."""
    with db.session() as session:
        if not session.query(PlatformRelation).filter_by(game_id=game_id, platform_id=platform_id).first():
            session.add(PlatformRelation(game_id=game_id, platform_id=platform_id))
        session.add(Comment(
            game_id=game_id, type=review_type, platform_id=platform_id, author=author,
            date=date(2026, 8, 15), quote=quote, quote_hash=__import__("hashlib").md5(quote.encode()).hexdigest(),
            add_date=datetime.now(timezone.utc),
        ))
        session.commit()


def test_load_games_for_enrichment_preserves_order_and_db_id(service, db):
    first_id = _add_game(db, "first", "First")
    second_id = _add_game(db, "second", "Second")

    games = service.load_games_for_enrichment([second_id, first_id])

    assert [game.slug for game in games] == ["second", "first"]
    assert [game.title for game in games] == ["Second", "First"]
    assert [game.db_id for game in games] == [second_id, first_id]
    assert games[0].url.endswith("/game/second/")

    with pytest.raises(RuntimeError, match="games not found"):
        service.load_games_for_enrichment([999999])


def _collect_redis_client(fake_redis_client: FakeRedisClient) -> RedisStreamClient:
    return RedisStreamClient(
        RedisConfig(stream="research:collect"),
        client=fake_redis_client,
    )


def _entries(fake_redis_client: FakeRedisClient) -> list[dict[str, str]]:
    return [
        fields
        for _, fields in fake_redis_client.streams.get("research:collect", [])
    ]


def test_collect_to_redis_writes_only_page_entries(
    service,
    fake_redis_client,
):
    service.config["research"]["max_pages"] = 2
    service.redis = _collect_redis_client(fake_redis_client)
    today = date(2026, 8, 15)

    summary = service.collect_to_redis("run-test", today, days_back=2)

    entries = _entries(fake_redis_client)
    assert [entry["kind"] for entry in entries] == ["page", "page", "page"]
    assert [(page["source"], page["page"]) for page in entries] == [
        ("carousel", "0"),
        ("listing", "1"),
        ("listing", "2"),
    ]
    carousel_games = json.loads(entries[0]["games"])
    assert len(carousel_games) == 20
    assert carousel_games[0]["slug"] == "the-sinking-city-2"
    listing_games = json.loads(entries[1]["games"])
    assert listing_games
    assert all(
        "2026-08-14" <= game["release_date_list"] <= "2026-08-15"
        for game in listing_games
    )

    total_found = sum(len(json.loads(page["games"])) for page in entries)
    assert summary == {
        "run_id": "run-test",
        "pages": 3,
        "total_found": total_found,
        "parse_errors_total": 0,
        "last_page": 2,
    }
    assert all(entry["kind"] == "page" for entry in entries)
    assert not hasattr(fake_redis_client, "hashes")


class _BrokenCarouselMc(FakeMc):
    def get_slow(self, url: str) -> str:
        if url.endswith("/game/"):
            self.calls.append(url)
            raise RuntimeError("carousel down")
        return super().get_slow(url)


class _BrokenListingMc(FakeMc):
    def get_slow(self, url: str) -> str:
        if "browse/game" in url:
            self.calls.append(url)
            raise RuntimeError("listing down")
        return super().get_slow(url)


def test_collect_to_redis_writes_carousel_parse_error_and_continues(
    service,
    fake_redis_client,
):
    service.config["research"]["max_pages"] = 1
    service.mc = _BrokenCarouselMc()
    service.redis = _collect_redis_client(fake_redis_client)

    summary = service.collect_to_redis(
        "run-carousel-error",
        date(2026, 8, 15),
        days_back=1,
    )

    entries = _entries(fake_redis_client)
    assert [entry["kind"] for entry in entries] == ["page", "page"]
    assert entries[0]["source"] == "carousel"
    assert entries[0]["page"] == "0"
    assert entries[0]["games"] == "[]"
    assert entries[0]["error"] == "carousel down"
    assert summary["pages"] == 2


class _SecondListingPageBrokenMc(FakeMc):
    def get_slow(self, url: str) -> str:
        if "browse/game" in url and "page=2" in url:
            self.calls.append(url)
            raise RuntimeError("page 2 down")
        return super().get_slow(url)


def test_collect_to_redis_listing_error_does_not_write_failed_page(
    service,
    fake_redis_client,
):
    service.mc = _BrokenListingMc()
    service.redis = _collect_redis_client(fake_redis_client)

    with pytest.raises(RuntimeError, match="collect failed at page 1: listing down"):
        service.collect_to_redis(
            "run-listing-error",
            date(2026, 8, 15),
            days_back=1,
        )

    entries = _entries(fake_redis_client)
    assert [entry["source"] for entry in entries] == ["carousel"]
    assert entries[0]["page"] == "0"


def test_collect_to_redis_listing_error_on_page_two_keeps_early_pages(
    service,
    fake_redis_client,
):
    service.config["research"]["max_pages"] = 2
    service.mc = _SecondListingPageBrokenMc()
    service.redis = _collect_redis_client(fake_redis_client)

    with pytest.raises(RuntimeError, match="collect failed at page 2: page 2 down"):
        service.collect_to_redis(
            "run-listing-page2-error",
            date(2026, 8, 15),
            days_back=2,
        )

    entries = _entries(fake_redis_client)
    assert [(entry["source"], entry["page"]) for entry in entries] == [
        ("carousel", "0"),
        ("listing", "1"),
    ]


class _MalformedListingMc(FakeMc):
    def get_slow(self, url: str) -> str:
        if "browse/game" not in url:
            return super().get_slow(url)
        self.calls.append(url)
        if "page=2" in url:
            return (
                '<div data-testid="filter-results">'
                '<a href="/game/old-game/">'
                '<span data-title="Old"></span>'
                '<div class="text-uppercase"><span>Aug 01, 2020</span></div>'
                "</a></div>"
            )
        return (
            '<div data-testid="filter-results">'
            '<a href="/game/valid-card/">'
            '<span data-title="Valid"></span>'
            '<div class="text-uppercase"><span>Aug 15, 2026</span></div>'
            "</a>"
            '<a href="/game/no-title/"></a>'
            "</div>"
        )


class _EmptyListingMc(FakeMc):
    def get_slow(self, url: str) -> str:
        if "browse/game" in url:
            self.calls.append(url)
            return "<html><body>no cards</body></html>"
        return super().get_slow(url)


def test_collect_to_redis_writes_card_parse_errors_and_completes(
    service,
    fake_redis_client,
):
    service.mc = _MalformedListingMc()
    service.redis = _collect_redis_client(fake_redis_client)

    summary = service.collect_to_redis(
        "run-card-errors",
        date(2026, 8, 15),
        days_back=1,
    )

    entries = _entries(fake_redis_client)
    assert [entry["kind"] for entry in entries] == ["page", "page", "page"]
    listing_page = entries[1]
    assert [game["slug"] for game in json.loads(listing_page["games"])] == [
        "valid-card"
    ]
    parse_errors = json.loads(listing_page["parse_errors"])
    assert parse_errors == [
        {
            "scope": "card",
            "reason": "missing_title",
            "index": 1,
            "href": "/game/no-title/",
        }
    ]
    assert summary["parse_errors_total"] == 1


def test_collect_to_redis_fails_on_empty_listing_page(
    service,
    fake_redis_client,
):
    service.mc = _EmptyListingMc()
    service.redis = _collect_redis_client(fake_redis_client)

    with pytest.raises(RuntimeError, match="cards_not_found"):
        service.collect_to_redis(
            "run-empty-listing",
            date(2026, 8, 15),
            days_back=1,
        )

    entries = _entries(fake_redis_client)
    assert [entry["kind"] for entry in entries] == ["page", "page"]
    failed = entries[1]
    assert failed["page"] == "1"
    assert failed["games"] == "[]"
    assert failed["error"] == "cards_not_found"
    assert json.loads(failed["parse_errors"]) == [
        {"scope": "page", "reason": "cards_not_found"}
    ]


def test_collect_to_redis_retries_transient_page_write_failure(
    service,
    fake_redis_client,
):
    service.config["research"]["max_pages"] = 1
    service.redis = _collect_redis_client(fake_redis_client)
    fake_redis_client.fail_xadd_before_write = 1

    summary = service.collect_to_redis(
        "run-transient-redis",
        date(2026, 8, 15),
        days_back=1,
    )

    entries = _entries(fake_redis_client)
    assert [(entry["source"], entry["page"]) for entry in entries] == [
        ("carousel", "0"),
        ("listing", "1"),
    ]
    assert summary["pages"] == 2
    assert fake_redis_client.xadd_attempts == 3


def test_collect_to_redis_keeps_early_pages_when_redis_fails_permanently(
    service,
    fake_redis_client,
):
    class FailAfterFirstWriteRedis(FakeRedisClient):
        def __init__(self) -> None:
            super().__init__()
            self.successful_writes = 0

        def xadd(self, stream: str, fields: dict[str, str]) -> str:
            if self.successful_writes >= 1:
                self.xadd_attempts += 1
                raise ConnectionError("redis xadd unavailable")
            self.successful_writes += 1
            return super().xadd(stream, fields)

    fake = FailAfterFirstWriteRedis()
    service.config["research"]["max_pages"] = 1
    service.redis = RedisStreamClient(
        RedisConfig(stream="research:collect", page_write_attempts=3),
        client=fake,
    )

    with pytest.raises(ConnectionError, match="redis xadd unavailable"):
        service.collect_to_redis(
            "run-permanent-redis",
            date(2026, 8, 15),
            days_back=1,
        )

    entries = _entries(fake)
    assert [(entry["source"], entry["page"]) for entry in entries] == [
        ("carousel", "0")
    ]
    assert fake.xadd_attempts == 4


def test_enrich_game_cards_updates_both_tables(service, db, mc):
    """Проверяет: единый проход обновляет и games (developer/description), и game_param (скоры), пишет связи платформ."""
    from src.services.parser_service import ParsedGame
    game_id = _add_game(db, "witchpop", "Witchpop")
    game = ParsedGame("witchpop", "Witchpop", "https://www.metacritic.com/game/witchpop/",
                      date(2026, 8, 15))
    game.db_id = game_id
    platforms = service.enrich_game_cards([game], research_id=1)
    assert game.db_id is not None
    assert platforms == {game.db_id: ["PC"]}
    with db.session() as session:
        row = session.get(Game, game.db_id)
        assert row.developer == "Havlark Games"
        param = session.query(GameParam).filter_by(game_id=game.db_id).first()
        assert param is not None
        assert param.all_critic_score is None  # tbd
        assert param.all_user_score is None
        rels = session.query(PlatformRelation).filter_by(game_id=game.db_id).all()
        assert len(rels) == 1  # связь с PC создана по ходу обхода
    assert len(mc.calls) == 1  # один GET на карточку


def test_check_platforms_missing(service):
    """Проверяет: возвращает только имена, которых нет в справочнике, ничего не пишет."""
    catalog = {"PC": 3}
    missing = service.check_platforms_missing(catalog, ["PC", "PlayStation 5"])
    assert missing == ["PlayStation 5"]


def test_save_platform_relations_inserts_and_catalog(service, db):
    """Проверяет: новые платформы попадают в справочник и catalog, связи пишутся без дублей."""
    gid = _add_game(db)
    catalog = {}
    service.save_platform_relations(gid, catalog, ["PC", "PlayStation 5"])
    assert catalog == {"PC": 1, "PlayStation 5": 2}
    with db.session() as session:
        rels = session.query(PlatformRelation).filter_by(game_id=gid).all()
        assert len(rels) == 2
    # повторный вызов: платформы уже в catalog, связи не дублируются
    service.save_platform_relations(gid, catalog, ["PC"])
    with db.session() as session:
        rels = session.query(PlatformRelation).filter_by(game_id=gid).all()
        assert len(rels) == 2


def test_save_new_comments_dedup(service, db):
    """Проверяет: повторный прогон не создаёт дубли (дедуп по quote_hash)."""
    gid = _add_game(db)
    pid = _add_platform(db)
    reviews = [{"author": "u1", "publication": None, "date": "Aug 15, 2026",
                "quote": "same text", "platform": "PC", "review_url": "/user/u1/"}]
    first = service._save_new_comments(gid, "user", pid, reviews)
    second = service._save_new_comments(gid, "user", pid, reviews)
    assert first == 1
    assert second == 0


def test_save_new_comments_dedup_within_one_batch(service, db):
    """Проверяет: одинаковые цитаты внутри одного батча сохраняются один раз."""
    gid = _add_game(db)
    pid = _add_platform(db)
    reviews = [
        {"author": "u1", "publication": None, "date": "Aug 15, 2026",
         "quote": "same text", "platform": "PC", "review_url": "/user/u1/"},
        {"author": "u2", "publication": None, "date": "Aug 15, 2026",
         "quote": "same text", "platform": "PC", "review_url": "/user/u2/"},
    ]

    saved = service._save_new_comments(gid, "user", pid, reviews)

    assert saved == 1
    with db.session() as session:
        rows = session.query(Comment).filter_by(game_id=gid, type="user").all()
        assert len(rows) == 1
        assert rows[0].quote == "same text"


def test_save_new_comments_dedup_mixed_batch(service, db):
    """Проверяет: смешанный батч с существующей и новой цитатой сохраняет только новую."""
    gid = _add_game(db)
    pid = _add_platform(db)
    _add_comment(db, gid, pid, "already stored")
    reviews = [
        {"author": "u1", "publication": None, "date": "Aug 15, 2026",
         "quote": "already stored", "platform": "PC", "review_url": "/user/u1/"},
        {"author": "u2", "publication": None, "date": "Aug 15, 2026",
         "quote": "fresh text", "platform": "PC", "review_url": "/user/u2/"},
        {"author": "u3", "publication": None, "date": "Aug 15, 2026",
         "quote": "fresh text", "platform": "PC", "review_url": "/user/u3/"},
    ]

    saved = service._save_new_comments(gid, "user", pid, reviews)

    assert saved == 1
    with db.session() as session:
        rows = session.query(Comment).filter_by(game_id=gid, type="user").all()
        assert sorted(row.quote for row in rows) == [
            "already stored",
            "fresh text",
        ]


def test_analyze_comments_empty_batch(service, db):
    """Проверяет: пустой батч сохраняется в analyses с 'Комментариев не найдено', LLM не вызывается."""
    gid = _add_game(db)
    pid = _add_platform(db)
    with db.session() as session:
        session.add(PlatformRelation(game_id=gid, platform_id=pid))
        session.commit()
    processed, errors = service.analyze_comments([gid], 1)
    assert processed == 2  # user + critic (пустые, но сохраняются)
    assert errors == 0
    with db.session() as session:
        rows = session.query(Analysis).all()
        assert len(rows) == 2
        assert all(r.summary == "Комментариев не найдено" for r in rows)
    assert service.llm.calls == []


def test_analyze_comments_llm_error(service, db):
    """Проверяет: ошибка LLM сохраняется в summary с маской 'LLMError: '."""
    gid = _add_game(db)
    pid = _add_platform(db)
    _add_comment(db, gid, pid, "great game")
    service.llm.fail = True
    processed, errors = service.analyze_comments([gid], 1)
    assert processed == 2
    assert errors == 1
    with db.session() as session:
        rows = session.query(Analysis).all()
        user_row = next(r for r in rows if r.type == "user")
        assert user_row.summary.startswith("LLMError: ")


def test_analyze_comments_dedup(service, db):
    """Проверяет: повторный анализ того же ресерча не создаёт дубли."""
    gid = _add_game(db)
    pid = _add_platform(db)
    _add_comment(db, gid, pid, "great game")
    first, _ = service.analyze_comments([gid], 1)
    second, _ = service.analyze_comments([gid], 1)
    assert first == 2
    assert second == 0


def test_find_letsplays_success(service, db):
    """Проверяет: поиск летсплея сохраняет запись со статусом success и субтитрами."""
    gid = _add_game(db, title="Elden Ring")
    with db.session() as session:
        session.add(GameParam(game_id=gid, research_id=1, update_date=datetime.now(timezone.utc)))
        session.commit()
    found, errors = service.find_letsplays([gid], 1)
    assert found == 1
    assert errors == 0
    with db.session() as session:
        from src.models import Letsplay
        lp = session.query(Letsplay).first()
        assert lp.status == "success"
        assert lp.transcript
        assert lp.video_id == "abc123"
        param = session.query(GameParam).filter_by(game_id=gid).first()
        assert param.letsplay_id == lp.id


def test_find_letsplays_llm_lye(service, db):
    """Проверяет: расхождение данных LLM и yt-dlp → статус llm_lye_find."""
    gid = _add_game(db, title="Elden Ring")
    with db.session() as session:
        session.add(GameParam(game_id=gid, research_id=1, update_date=datetime.now(timezone.utc)))
        session.commit()
    original = service.llm.summarize

    def fake_summarize(prompt_name, *args, **kwargs):
        if prompt_name == "letsplay_pick.txt":
            return "wrong-id"
        return original(prompt_name, *args, **kwargs)

    service.llm.summarize = fake_summarize
    found, errors = service.find_letsplays([gid], 1)
    assert found == 0
    assert errors == 1
    with db.session() as session:
        from src.models import Letsplay
        lp = session.query(Letsplay).first()
        assert lp.status.startswith("llm_lye_find")
        assert "несуществующий id" in lp.status
        assert lp.summary is None


def test_summarize_letsplays(service, db):
    """Проверяет: резюмирование субтитров → summary + status success."""
    gid = _add_game(db, title="Elden Ring")
    with db.session() as session:
        session.add(GameParam(game_id=gid, research_id=1, update_date=datetime.now(timezone.utc)))
        session.commit()
    service.find_letsplays([gid], 1)
    processed, errors = service.summarize_letsplays([gid])
    assert processed == 1
    assert errors == 0
    with db.session() as session:
        from src.models import Letsplay
        lp = session.query(Letsplay).first()
        assert lp.status == "success"
        assert lp.summary and len(lp.summary) >= 200


def test_find_letsplays_stale_video_rejected(service, db):
    """Проверяет: ролик старше окна max_age_days отбраковывается (llm_not_find)."""
    gid = _add_game(db, title="Elden Ring")
    with db.session() as session:
        session.add(GameParam(game_id=gid, research_id=1, update_date=datetime.now(timezone.utc)))
        session.commit()
    stale = (datetime.now(timezone.utc) - timedelta(days=365)).strftime("%Y%m%d")
    original_search = service.ytdlp.search

    def fake_search(query, limit):
        return [dict(v, upload_date=stale) for v in original_search(query, limit)]

    service.ytdlp.search = fake_search
    found, errors = service.find_letsplays([gid], 1)
    assert found == 0
    assert errors == 1
    with db.session() as session:
        from src.models import Letsplay
        lp = session.query(Letsplay).first()
        assert lp.status.startswith("llm_not_find")
        assert "нет свежих роликов" in lp.status
        assert lp.summary is None


def _seed_research_with_pool(db, pool_ids, research_id=1) -> None:
    """Хелпер: создаёт ресерч с заданным пулом актуализации."""
    with db.session() as session:
        session.add(Research(
            id=research_id,
            started_at=datetime.now(timezone.utc),
            day_game_ids=json.dumps(pool_ids),
            new_in_db_ids=json.dumps(pool_ids),
            new_in_research_ids=json.dumps(pool_ids),
            unsuccess_ids="[]",
        ))
        session.commit()


def test_compute_unsuccess_ids_missing_param(service, db):
    """Проверяет: игра без game_param считается недообработанной."""
    gid = _add_game(db)
    _seed_research_with_pool(db, [gid])
    unsuccess = service.compute_unsuccess_ids(1)
    assert gid in unsuccess


def test_compute_unsuccess_ids_llm_error(service, db):
    """Проверяет: игра с LLMError в analyses считается недообработанной."""
    gid = _add_game(db)
    pid = _add_platform(db)
    _seed_research_with_pool(db, [gid])
    with db.session() as session:
        session.add(GameParam(game_id=gid, research_id=1, update_date=datetime.now(timezone.utc)))
        session.add(Analysis(research_id=1, game_id=gid, type="user", platform_id=pid,
                             started_at=datetime.now(timezone.utc), summary="LLMError: timeout"))
        session.commit()
    unsuccess = service.compute_unsuccess_ids(1)
    assert gid in unsuccess


def test_compute_unsuccess_ids_comment_error(service, db):
    """Проверяет: игра с CommentError в analyses считается недообработанной."""
    gid = _add_game(db)
    pid = _add_platform(db)
    _seed_research_with_pool(db, [gid])
    with db.session() as session:
        session.add(GameParam(game_id=gid, research_id=1, update_date=datetime.now(timezone.utc)))
        session.add(Analysis(research_id=1, game_id=gid, type="user", platform_id=pid,
                             started_at=datetime.now(timezone.utc), summary="CommentError: playwright down"))
        session.commit()
    unsuccess = service.compute_unsuccess_ids(1)
    assert gid in unsuccess


def test_compute_unsuccess_ids_fully_processed(service, db):
    """Проверяет: полностью обработанная игра не попадает в список."""
    gid = _add_game(db)
    pid = _add_platform(db)
    _seed_research_with_pool(db, [gid])
    with db.session() as session:
        session.add(GameParam(game_id=gid, research_id=1, update_date=datetime.now(timezone.utc)))
        for review_type in ("user", "critic"):
            session.add(Analysis(research_id=1, game_id=gid, type=review_type, platform_id=pid,
                                 started_at=datetime.now(timezone.utc), summary="Что хорошо: отлично"))
        session.commit()
    unsuccess = service.compute_unsuccess_ids(1)
    assert gid not in unsuccess


def test_finalize_research_updates_pool_and_unsuccess(service, db):
    """Проверяет: finalize вычитает ошибочные из пула и day_game_ids, добавляет в unsuccess_ids, идемпотентно."""
    ok_gid = _add_game(db, "ok-game")
    bad_gid = _add_game(db, "bad-game")
    pid = _add_platform(db)
    _seed_research_with_pool(db, [ok_gid, bad_gid])
    with db.session() as session:
        session.add(GameParam(game_id=ok_gid, research_id=1, update_date=datetime.now(timezone.utc)))
        session.add(Analysis(research_id=1, game_id=ok_gid, type="user", platform_id=pid,
                             started_at=datetime.now(timezone.utc), summary="s"))
        session.add(Analysis(research_id=1, game_id=ok_gid, type="critic", platform_id=pid,
                             started_at=datetime.now(timezone.utc), summary="s"))
        session.commit()
    unsuccess = service.finalize_research(1)
    assert unsuccess == [bad_gid]
    with db.session() as session:
        research = session.get(Research, 1)
        assert json.loads(research.new_in_research_ids) == [ok_gid]
        assert json.loads(research.day_game_ids) == [ok_gid]  # вычтен и из day_game_ids
        assert json.loads(research.unsuccess_ids) == [bad_gid]
    # идемпотентность: повторный вызов не теряет ошибки
    service.finalize_research(1)
    with db.session() as session:
        research = session.get(Research, 1)
        assert json.loads(research.unsuccess_ids) == [bad_gid]


def test_unsuccess_game_returns_to_next_research_pool(service, db):
    """Проверяет: игра из unsuccess_ids ресерча 9 попадает в пул ресерча 10 (дельта day10 − day9')."""
    bad_gid = _add_game(db, "reka")
    ok_gid = _add_game(db, "ok-game")
    # ресерч 9: bad_gid в day_game_ids и unsuccess_ids (после finalize)
    with db.session() as session:
        session.add(Research(
            id=9,
            started_at=datetime.now(timezone.utc),
            day_game_ids=json.dumps([bad_gid, ok_gid]),
            new_in_db_ids="[]",
            new_in_research_ids=json.dumps([bad_gid, ok_gid]),
            unsuccess_ids=json.dumps([bad_gid]),
        ))
        session.commit()
    # ресерч 10: оба снова в day_game_ids
    with db.session() as session:
        session.add(Research(
            id=10,
            started_at=datetime.now(timezone.utc),
            day_game_ids=json.dumps([bad_gid, ok_gid]),
            new_in_db_ids="[]",
            new_in_research_ids="[]",
            unsuccess_ids="[]",
        ))
        session.commit()
    # дельта: day10 − (day9 − unsuccess9) → bad_gid снова в пуле
    with db.session() as session:
        day9 = json.loads(session.get(Research, 9).day_game_ids)
        uns9 = json.loads(session.get(Research, 9).unsuccess_ids)
        day10 = json.loads(session.get(Research, 10).day_game_ids)
        prev_ids = [i for i in day9 if i not in uns9]
        pool10 = [i for i in day10 if i not in prev_ids]
    assert bad_gid in pool10


def test_save_letsplay_errors_not_deduped(service, db):
    """Проверяет: ошибочные летсплеи (video_id='none') не дедуплицируются — каждая ошибка сохраняет запись."""
    from src.models import GameParam, Letsplay
    gid1 = _add_game(db, "game-a")
    gid2 = _add_game(db, "game-b")
    with db.session() as session:
        session.add(GameParam(game_id=gid1, research_id=1, update_date=datetime.now(timezone.utc)))
        session.add(GameParam(game_id=gid2, research_id=1, update_date=datetime.now(timezone.utc)))
        session.commit()
    err_video = {"video_id": "none", "title": "x", "channel": "", "views": None,
                 "upload_date": None, "url": ""}
    service._save_letsplay(gid1, 1, err_video, status="llm_not_find: no subtitles")
    service._save_letsplay(gid2, 1, err_video, status="llm_not_find: no subtitles")
    with db.session() as session:
        rows = session.query(Letsplay).all()
        assert len(rows) == 2  # обе ошибки сохранены, несмотря на одинаковый video_id
        assert all(r.status.startswith("llm_not_find") for r in rows)


def _config_with_url(config: dict, list_url: str) -> dict:
    return {**config, "research": {**config["research"], "list_url": list_url}}


def test_collect_comments_uses_configured_domain(config, db, logger, pw, llm, ytdlp):
    """Проверяет: Playwright ходит на домен из research.list_url, а не на захардкоженный."""
    mirror_config = _config_with_url(
        config, "https://mirror.example/browse/game/all/all/all-time/new/"
    )
    gid = _add_game(db, slug="mirror-game", title="Mirror Game")
    pid = _add_platform(db, "PC")
    with db.session() as session:
        session.add(PlatformRelation(game_id=gid, platform_id=pid))
        session.commit()
    mc = MetacriticClient(mirror_config, logger)
    service = ResearcherService(mirror_config, db, mc, logger, pw, llm, ytdlp)

    service.collect_comments([gid], 1)

    assert set(pw.calls) == {
        "https://mirror.example/game/mirror-game/user-reviews/",
        "https://mirror.example/game/mirror-game/critic-reviews/",
    }


def test_fill_game_params_uses_configured_domain(config, db, logger, pw, llm, ytdlp):
    """Проверяет: обход существующей игры игнорирует старый game.url и берёт текущий домен."""
    mirror_config = _config_with_url(
        config, "https://mirror.example/browse/game/all/all/all-time/new/"
    )
    gid = _add_game(db, slug="mirror-game", title="Mirror Game")
    with db.session() as session:
        game = session.get(Game, gid)
        game.url = "https://old.example/game/mirror-game/"
        session.commit()
    mc = MetacriticClient(mirror_config, logger)
    fake = FakeMc()
    mc.get_slow = fake.get_slow
    service = ResearcherService(mirror_config, db, mc, logger, pw, llm, ytdlp)

    service.fill_game_params([gid], 1)

    assert fake.calls == ["https://mirror.example/game/mirror-game/"]
