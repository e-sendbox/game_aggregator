from __future__ import annotations

import html as html_lib
import json
from datetime import date
from typing import Iterable, Mapping


def listing_date(value: date) -> str:
    return value.strftime("%b %d, %Y")


def listing_card(
    slug: str = "game-one",
    title: str = "Game One",
    release_date: date | str | None = None,
    *,
    href: str | None = None,
    include_title: bool = True,
    title_text: str | None = None,
    include_date: bool = True,
    date_text: str | None = None,
    cover_url: str | None = "https://img.test/cover.jpg",
    include_cover: bool = True,
    cover_src: str | None = None,
    description: str | None = "Test description",
    include_description: bool = True,
    description_text: str | None = None,
    raw_title_html: str | None = None,
) -> str:
    effective_href = href if href is not None else f"/game/{slug}/"
    if title_text is not None:
        effective_title = title_text
    else:
        effective_title = html_lib.escape(title, quote=True)

    parts: list[str] = [f'<a href="{html_lib.escape(effective_href, quote=True)}">']
    if raw_title_html is not None:
        parts.append(raw_title_html)
    elif include_title:
        parts.append(f'<h3><span data-title="{effective_title}">{effective_title}</span></h3>')

    if include_date:
        if date_text is not None:
            shown_date = date_text
        elif isinstance(release_date, date):
            shown_date = listing_date(release_date)
        elif isinstance(release_date, str):
            shown_date = release_date
        else:
            shown_date = ""
        parts.append(
            f'<div class="text-uppercase text-xs"><span>{html_lib.escape(shown_date)}</span></div>'
        )

    if include_cover:
        src = cover_url if cover_src is None else cover_src
        if src is not None:
            parts.append(
                f'<img src="{html_lib.escape(str(src), quote=True)}" alt="cover">'
            )

    if include_description:
        text = description if description_text is None else description_text
        if text is not None:
            parts.append(
                f'<div class="line-clamp-2"><span>{html_lib.escape(str(text))}</span></div>'
            )
    parts.append("</a>")
    return "".join(parts)


def listing_html(cards: Iterable[str]) -> str:
    body = "".join(cards)
    return (
        '<!doctype html><html><body>'
        f'<div data-testid="filter-results">{body}</div>'
        "</body></html>"
    )


def empty_listing_html() -> str:
    return "<!doctype html><html><body><div>No games found</div></body></html>"


def broken_html() -> str:
    return "<html><body><div data-testid=\"filter-results\"><span>broken"


def carousel_card(
    slug: str = "carousel-game",
    title: str = "Carousel Game",
    *,
    include_link: bool = True,
    include_title: bool = True,
    title_text: str | None = None,
    href: str | None = None,
    cover_url: str | None = "https://img.test/carousel.jpg",
    include_cover: bool = True,
    cover_src: str | None = None,
    link_inside: bool = True,
) -> str:
    effective_href = href if href is not None else f"/game/{slug}/"
    if title_text is not None:
        effective_title = title_text
    else:
        effective_title = html_lib.escape(title, quote=True)

    image_html = ""
    if include_cover:
        src = cover_url if cover_src is None else cover_src
        if src is not None:
            image_html = (
                '<div data-testid="product-card-image-container">'
                f'<img src="{html_lib.escape(str(src), quote=True)}" alt="cover">'
                "</div>"
            )
    title_html = (
        f'<h3 data-testid="product-card-title" title="{effective_title}">{effective_title}</h3>'
        if include_title
        else ""
    )
    anchors = (
        f'<a data-testid="product-card-content" href="{html_lib.escape(effective_href, quote=True)}">'
        f"{title_html}{image_html}</a>"
    )
    if include_link:
        content = anchors if link_inside else f"{title_html}{image_html}"
    else:
        content = f"{title_html}{image_html}"
    return f'<div data-testid="product-card">{content}</div>'


def nuxt_payload(dates: Mapping[str, str | None]) -> str:
    items: list[dict[str, str]] = []
    for slug, value in dates.items():
        item: dict[str, str] = {"slug": slug}
        if value is not None:
            item["releaseDate"] = value
        items.append(item)
    payload = [
        {
            "meta": {"componentName": "new-releases-carousel"},
            "data": {"items": items},
        }
    ]
    return json.dumps(payload, ensure_ascii=False)


def home_html(
    cards: Iterable[str],
    dates: Mapping[str, str | None] | None = None,
    *,
    include_carousel: bool = True,
    include_nuxt: bool = True,
    nuxt_json: str | None = None,
    broken_nuxt: bool = False,
) -> str:
    cards_html = "".join(cards)
    carousel = (
        f'<div data-testid="new-game-release-carousel">{cards_html}</div>'
        if include_carousel
        else ""
    )
    script = ""
    if broken_nuxt:
        script = (
            '<script type="application/json" id="__NUXT_DATA__">'
            '{"broken": [1, 2'
            "</script>"
        )
    elif nuxt_json is not None:
        script = (
            '<script type="application/json" id="__NUXT_DATA__">'
            f"{nuxt_json}</script>"
        )
    elif include_nuxt and dates is not None:
        script = (
            '<script type="application/json" id="__NUXT_DATA__">'
            f"{nuxt_payload(dates)}</script>"
        )
    return f"<!doctype html><html><head>{script}</head><body>{carousel}</body></html>"


def game_page_html(
    slug: str,
    title: str = "Game",
    *,
    developer: str = "Test Developer",
    description: str = "Test game description",
    metascore: str | None = "85",
    userscore: str | None = "8.5",
    release_date: str = "2026-12-29",
    platforms: Iterable[str] = ("PC", "PlayStation 5"),
    platform_scores: Mapping[str, str] | None = None,
    related_slugs: Iterable[str] = (),
    video_url: str | None = "https://video.test/trailer.mp4",
) -> str:
    platform_list = list(platforms)
    ld: dict = {
        "@type": "VideoGame",
        "name": title,
        "description": description,
        "datePublished": release_date,
        "gamePlatform": platform_list,
    }
    if video_url:
        ld["trailer"] = {"contentUrl": video_url}
    scores_html = ""
    if metascore is not None:
        scores_html += (
            '<div data-testid="global-score-wrapper">'
            '<span data-testid="global-score-header">Metascore</span>'
            f'<span data-testid="global-score">{metascore}</span></div>'
        )
    if userscore is not None:
        scores_html += (
            '<div data-testid="global-score-wrapper">'
            '<span data-testid="global-score-header">User score</span>'
            f'<span data-testid="global-score">{userscore}</span></div>'
        )
    p_scores = dict(platform_scores or {})
    platform_rows = []
    for name in platform_list:
        score = p_scores.get(name, metascore or "")
        platform_rows.append(
            f'<a href="/game/{slug}/critic-reviews/">'
            f'<span class="game-platform-logo"><span title="{html_lib.escape(name)}"></span></span>'
            f'<span class="c-siteReviewScore">{html_lib.escape(str(score))}</span>'
            "</a>"
        )
    platforms_html = (
        f'<div data-testid="all-platforms">{"".join(platform_rows)}</div>'
        if platform_rows
        else ""
    )
    related_html = ""
    rel = list(related_slugs)
    if rel:
        links = "".join(f'<a href="/game/{s}/">{s}</a>' for s in rel)
        related_html = f'<div data-testid="carousel-products">{links}</div>'
    return (
        "<!doctype html><html><head>"
        f'<script type="application/ld+json">{json.dumps(ld, ensure_ascii=False)}</script>'
        "</head><body>"
        f'<div data-testid="hero-summary-developer">Developer: {html_lib.escape(developer)}</div>'
        f"{scores_html}{platforms_html}{related_html}"
        "</body></html>"
    )


def user_reviews_html(reviews: Iterable[Mapping[str, str]] = ()) -> str:
    cards = []
    for item in reviews:
        author = html_lib.escape(item.get("author", "user1"))
        quote = html_lib.escape(item.get("quote", "Great game"))
        date_text = html_lib.escape(item.get("date", "Dec 29, 2026"))
        platform_name = html_lib.escape(item.get("platform", "PC"))
        cards.append(
            '<div data-testid="review-card">'
            f'<a data-testid="review-card-header" href="/user/{author}">{author}</a>'
            f'<span data-testid="review-card-date">{date_text}</span>'
            f'<span data-testid="review-quote-text">{quote}</span>'
            f'<span class="game-review-footer__platform">{platform_name}</span>'
            "</div>"
        )
    return "<!doctype html><html><body>" + "".join(cards) + "</body></html>"
