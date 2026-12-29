from __future__ import annotations

from datetime import date

from tests.unit.agent.conftest import FIXTURES


def test_parse_listing_returns_cards(parser):
    """Проверяет: из HTML листинга парсятся карточки с slug/title/url/датой."""
    html = (FIXTURES / "listing.html").read_text(encoding="utf-8")
    games = parser.parse_listing(html, "https://www.metacritic.com")
    assert len(games) > 0
    game = games[0]
    assert game.slug
    assert game.title
    assert game.url.startswith("https://www.metacritic.com/game/")
    assert game.release_date_list is not None


def test_parse_listing_filters_today(parser):
    """Проверяет: фильтр по дате оставляет только игры за сегодня."""
    html = (FIXTURES / "listing.html").read_text(encoding="utf-8")
    games = parser.parse_listing(html, "https://www.metacritic.com")
    today = date(2026, 8, 15)
    today_games = [g for g in games if g.release_date_list == today]
    assert len(today_games) == 2
    assert all(g.release_date_list == today for g in today_games)


def test_parse_game_page_developer(parser):
    """Проверяет: из карточки игры парсится developer."""
    html = (FIXTURES / "game_page.html").read_text(encoding="utf-8")
    data = parser.parse_game_page(html)
    assert data["developer"] == "Havlark Games"


def test_parse_game_scores_video_from_trailer(parser):
    """Проверяет: video_url берётся из поля trailer JSON-LD (embedUrl/contentUrl) в parse_game_scores."""
    html = (FIXTURES / "game_page.html").read_text(encoding="utf-8")
    data = parser.parse_game_scores(html)
    assert data["video_url"] is None  # у witchpop трейлера нет
    # эмулируем карточку с трейлером
    html_with_trailer = html.replace(
        '"@type":"VideoGame"',
        '"@type":"VideoGame","trailer":{"embedUrl":"https://cdn.jwplayer.com/players/ABC.html"}',
        1,
    )
    data2 = parser.parse_game_scores(html_with_trailer)
    assert data2["video_url"] == "https://cdn.jwplayer.com/players/ABC.html"


def test_parse_game_scores_tbd_is_none(parser):
    """Проверяет: скоры tbd превращаются в None."""
    html = (FIXTURES / "game_page.html").read_text(encoding="utf-8")
    data = parser.parse_game_scores(html)
    assert data["all_critic_score"] is None
    assert data["all_user_score"] is None


def test_parse_game_scores_platforms(parser):
    """Проверяет: платформы из JSON-LD карточки."""
    html = (FIXTURES / "game_page.html").read_text(encoding="utf-8")
    data = parser.parse_game_scores(html)
    assert data["platforms"] == ["PC"]


def test_parse_review_cards_user(parser):
    """Проверяет: из карточек юзер-отзывов парсятся автор/дата/текст/платформа/ссылка."""
    html = (FIXTURES / "user_reviews.html").read_text(encoding="utf-8")
    reviews = parser.parse_review_cards(html)
    assert len(reviews) > 0
    review = reviews[0]
    assert review["author"]
    assert review["date"]
    assert review["quote"]
    assert review["platform"] == "PlayStation 5"
    assert review["review_url"].startswith("/user/")


def test_parse_review_cards_critic(parser):
    """Проверяет: у критик-отзывов есть publication и внешняя ссылка."""
    html = (FIXTURES / "critic_reviews.html").read_text(encoding="utf-8")
    reviews = parser.parse_review_cards(html)
    assert len(reviews) > 0
    review = reviews[0]
    assert review["publication"]
    assert review["review_url"].startswith("http")


def test_parse_new_releases_returns_cards(parser):
    """Проверяет: из главной парсится карусель New Releases (20 карточек с slug/title/датой/обложкой)."""
    html = (FIXTURES / "home_page.html").read_text(encoding="utf-8")
    games = parser.parse_new_releases(html, "https://www.metacritic.com")
    assert len(games) == 20
    game = games[0]
    assert game.slug
    assert game.title
    assert game.release_date_list is not None
    assert game.cover_url.startswith("https://www.metacritic.com/a/img/")
    assert game.url.startswith("https://www.metacritic.com/game/")


def test_parse_new_releases_all_have_dates(parser):
    """Проверяет: даты релиза всех 20 игр карусели выпарсены из Nuxt payload."""
    html = (FIXTURES / "home_page.html").read_text(encoding="utf-8")
    games = parser.parse_new_releases(html, "https://www.metacritic.com")
    assert len(games) == 20
    assert all(g.release_date_list is not None for g in games)


def test_parse_new_releases_no_carousel(parser):
    """Проверяет: без блока карусели возвращается пустой список и carousel_not_found."""
    errors = []
    games = parser.parse_new_releases(
        "<html><body>no carousel</body></html>",
        "https://www.metacritic.com",
        parse_errors=errors,
    )
    assert games == []
    assert errors == [{"scope": "page", "reason": "carousel_not_found"}]


def test_parse_listing_records_card_errors_and_keeps_valid(parser):
    html = """
    <html><body>
      <div data-testid="filter-results">
        <a href="/game/valid-game/">
          <span data-title="Valid Game"></span>
          <div class="text-uppercase"><span>Aug 15, 2026</span></div>
          <img src="https://example.com/cover.jpg">
          <div class="line-clamp-2"><span>Description</span></div>
        </a>
        <a href="/game/no-title/">
          <div class="text-uppercase"><span>Aug 15, 2026</span></div>
        </a>
        <a href="/game/BAD_SLUG/"><span data-title="Bad Slug"></span></a>
        <a href="/game/no-date/"><span data-title="No Date"></span></a>
        <a href="/game/bad-date/">
          <span data-title="Bad Date"></span>
          <div class="text-uppercase"><span>not a date</span></div>
        </a>
      </div>
    </body></html>
    """
    errors = []
    games = parser.parse_listing(
        html,
        "https://www.metacritic.com",
        parse_errors=errors,
    )
    assert [game.slug for game in games] == ["valid-game"]
    assert [(item["index"], item["reason"]) for item in errors] == [
        (1, "missing_title"),
        (2, "invalid_slug"),
        (3, "missing_release_date"),
        (4, "invalid_release_date"),
    ]


def test_parse_listing_records_cards_not_found(parser):
    errors = []
    games = parser.parse_listing(
        "<html><body>no cards</body></html>",
        "https://www.metacritic.com",
        parse_errors=errors,
    )
    assert games == []
    assert errors == [{"scope": "page", "reason": "cards_not_found"}]


def test_parse_new_releases_records_card_errors_and_keeps_valid(parser):
    html = """
    <html><body>
      <div data-testid="new-game-release-carousel">
        <div data-testid="product-card">
          <a data-testid="product-card-content" href="/game/valid-one/"></a>
          <h3 data-testid="product-card-title">Valid One</h3>
        </div>
        <div data-testid="product-card">
          <h3 data-testid="product-card-title">No Link</h3>
        </div>
        <div data-testid="product-card">
          <a data-testid="product-card-content" href="/game/BAD_SLUG/"></a>
          <h3 data-testid="product-card-title">Bad Slug</h3>
        </div>
        <div data-testid="product-card">
          <a data-testid="product-card-content" href="/game/no-title/"></a>
        </div>
      </div>
    </body></html>
    """
    errors = []
    games = parser.parse_new_releases(
        html,
        "https://www.metacritic.com",
        parse_errors=errors,
    )
    assert [game.slug for game in games] == ["valid-one"]
    assert [(item["index"], item["reason"]) for item in errors] == [
        (0, "missing_release_date"),
        (1, "missing_link"),
        (2, "invalid_slug"),
        (3, "missing_title"),
    ]


def test_parse_listing_normalizes_missing_and_broken_optional_fields(parser):
    html = """
    <html><body>
      <div data-testid="filter-results">
        <a href="/game/no-optional/">
          <span data-title="No Optional"></span>
          <div class="text-uppercase"><span>Aug 15, 2026</span></div>
        </a>
        <a href="/game/empty-optional/">
          <span data-title="Empty Optional"></span>
          <div class="text-uppercase"><span>Aug 15, 2026</span></div>
          <img src="">
          <div class="line-clamp-2"><span>   </span></div>
        </a>
        <a href="/game/broken-optional/">
          <span data-title="Broken Optional"></span>
          <div class="text-uppercase"><span>Aug 15, 2026</span></div>
          <img src="not-a-url">
          <div class="line-clamp-2"><span>Описание</span></div>
        </a>
      </div>
    </body></html>
    """
    errors = []
    games = parser.parse_listing(
        html,
        "https://www.metacritic.com",
        parse_errors=errors,
    )
    assert [game.slug for game in games] == [
        "no-optional",
        "empty-optional",
        "broken-optional",
    ]
    assert errors == []
    assert games[0].cover_url is None
    assert games[0].description is None
    assert games[1].cover_url is None
    assert games[1].description is None
    assert games[2].cover_url is None
    assert games[2].description == "Описание"


def test_parse_new_releases_normalizes_missing_and_broken_optional_fields(parser):
    html = """
    <html><body>
      <div data-testid="new-game-release-carousel">
        <div data-testid="product-card">
          <a data-testid="product-card-content" href="/game/no-optional/"></a>
          <h3 data-testid="product-card-title">No Optional</h3>
        </div>
        <div data-testid="product-card">
          <a data-testid="product-card-content" href="/game/empty-optional/"></a>
          <h3 data-testid="product-card-title">Empty Optional</h3>
          <div data-testid="product-card-image-container"><img src=""></div>
        </div>
        <div data-testid="product-card">
          <a data-testid="product-card-content" href="/game/broken-optional/"></a>
          <h3 data-testid="product-card-title">Broken Optional</h3>
          <div data-testid="product-card-image-container"><img src="broken"></div>
        </div>
      </div>
      <script id="__NUXT_DATA__" type="application/json">
      [{"meta": {"componentName": "new-releases-carousel"}, "data": {"items": [
        {"slug": "no-optional", "releaseDate": "2026-08-15"},
        {"slug": "empty-optional", "releaseDate": "2026-08-15"},
        {"slug": "broken-optional", "releaseDate": "2026-08-15"}
      ]}}]
      </script>
    </body></html>
    """
    errors = []
    games = parser.parse_new_releases(
        html,
        "https://www.metacritic.com",
        parse_errors=errors,
    )
    assert [game.slug for game in games] == [
        "no-optional",
        "empty-optional",
        "broken-optional",
    ]
    assert errors == []
    assert all(game.cover_url is None for game in games)
    assert all(game.description is None for game in games)
