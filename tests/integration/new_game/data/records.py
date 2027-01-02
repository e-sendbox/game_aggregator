from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import date
from typing import Any


@dataclass
class PageRecord:
    kind: str
    run_id: str
    source: str
    page: int
    games: list[dict[str, Any]]
    parse_errors: list[dict[str, Any]]
    collected_at: str
    error: str | None
    fields: dict[str, str]

    @property
    def has_error_field(self) -> bool:
        return "error" in self.fields

    @property
    def slugs(self) -> list[str]:
        return [str(g.get("slug")) for g in self.games]


def decode_page_record(fields: dict[str, str]) -> PageRecord:
    raw_page = fields.get("page", "0")
    try:
        page_num = int(raw_page)
    except (TypeError, ValueError):
        page_num = -1
    return PageRecord(
        kind=str(fields.get("kind") or ""),
        run_id=str(fields.get("run_id") or ""),
        source=str(fields.get("source") or ""),
        page=page_num,
        games=json.loads(fields.get("games") or "[]"),
        parse_errors=json.loads(fields.get("parse_errors") or "[]"),
        collected_at=str(fields.get("collected_at") or ""),
        error=fields.get("error"),
        fields=dict(fields),
    )


def expected_game_payload(
    *,
    slug: str,
    title: str,
    base_url: str,
    release_date: date | None,
    cover_url: str | None = None,
    description: str | None = None,
) -> dict[str, Any]:
    return {
        "slug": slug,
        "title": title,
        "url": f"{base_url}/game/{slug}/",
        "release_date_list": release_date.isoformat() if release_date else None,
        "cover_url": cover_url,
        "description": description,
    }


def listing_game(
    slug: str,
    title: str,
    release_date: date,
    *,
    base_url: str,
    cover_url: str | None = "https://img.test/cover.jpg",
    description: str | None = "Test description",
) -> dict[str, Any]:
    return expected_game_payload(
        slug=slug,
        title=title,
        base_url=base_url,
        release_date=release_date,
        cover_url=cover_url,
        description=description,
    )


def carousel_game(
    slug: str,
    title: str,
    release_date: date | None,
    *,
    base_url: str,
    cover_url: str | None = "https://img.test/carousel.jpg",
) -> dict[str, Any]:
    return expected_game_payload(
        slug=slug,
        title=title,
        base_url=base_url,
        release_date=release_date,
        cover_url=cover_url,
        description=None,
    )


def summarize_pages(records: list[PageRecord]) -> dict[str, int]:
    listing_pages = [r for r in records if r.source == "listing"]
    return {
        "pages": len(records),
        "total_found": sum(len(r.games) for r in records),
        "parse_errors_total": sum(len(r.parse_errors) for r in records),
        "last_page": max((r.page for r in listing_pages), default=0),
    }


def expected_summary(
    run_id: str,
    *,
    pages: int,
    total_found: int,
    parse_errors_total: int,
    last_page: int,
) -> dict[str, Any]:
    return {
        "run_id": run_id,
        "pages": pages,
        "total_found": total_found,
        "parse_errors_total": parse_errors_total,
        "last_page": last_page,
    }


def collect_error_reasons(errors: list[dict[str, Any]]) -> list[str]:
    return [str(item.get("reason")) for item in errors]
