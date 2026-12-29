from __future__ import annotations

from datetime import date
from typing import Iterable, Mapping

from tests.integration.new_game.clients.metacritic_emulator import (
    MetacriticEmulator,
    RequestGate,
)
from tests.integration.new_game.data import pages


class EmulatorSteps:
    def __init__(self, emulator: MetacriticEmulator) -> None:
        self.emulator = emulator

    def clear(self) -> None:
        self.emulator.clear()

    def serve_home(
        self,
        cards: Iterable[str],
        dates: Mapping[str, str | None] | None = None,
        *,
        include_carousel: bool = True,
        include_nuxt: bool = True,
        broken_nuxt: bool = False,
        nuxt_json: str | None = None,
        status: int = 200,
        delay: float = 0.0,
        drop: bool = False,
        gate: RequestGate | None = None,
        callback=None,
    ) -> None:
        body = pages.home_html(
            cards,
            dates,
            include_carousel=include_carousel,
            include_nuxt=include_nuxt,
            broken_nuxt=broken_nuxt,
            nuxt_json=nuxt_json,
        )
        self.emulator.set_home(
            body,
            status=status,
            delay=delay,
            drop=drop,
            gate=gate,
            callback=callback,
        )

    def serve_empty_home(self) -> None:
        self.serve_home([], {}, include_carousel=True)

    def serve_home_drop(self) -> None:
        self.emulator.set_home("", drop=True)

    def serve_home_error(self, status: int = 503) -> None:
        self.emulator.set_home("error", status=status)

    def serve_listing(
        self,
        page: int,
        cards: Iterable[str],
        *,
        status: int = 200,
        delay: float = 0.0,
        drop: bool = False,
        gate: RequestGate | None = None,
        callback=None,
    ) -> None:
        self.emulator.set_listing(
            page,
            pages.listing_html(cards),
            status=status,
            delay=delay,
            drop=drop,
            gate=gate,
            callback=callback,
        )

    def serve_listing_html(
        self,
        page: int,
        html: str,
        *,
        status: int = 200,
        delay: float = 0.0,
        drop: bool = False,
        gate: RequestGate | None = None,
        callback=None,
    ) -> None:
        self.emulator.set_listing(
            page,
            html,
            status=status,
            delay=delay,
            drop=drop,
            gate=gate,
            callback=callback,
        )

    def serve_listing_cards_for_days(
        self,
        page: int,
        games: Iterable[dict],
        *,
        delay: float = 0.0,
        gate: RequestGate | None = None,
    ) -> None:
        cards = []
        for game in games:
            cards.append(
                pages.listing_card(
                    slug=game["slug"],
                    title=game["title"],
                    release_date=game.get("release_date"),
                    date_text=game.get("date_text"),
                    include_date=game.get("include_date", True),
                    cover_url=game.get("cover_url", "https://img.test/cover.jpg"),
                    include_cover=game.get("include_cover", True),
                    cover_src=game.get("cover_src"),
                    description=game.get("description", "Test description"),
                    include_description=game.get("include_description", True),
                    description_text=game.get("description_text"),
                    include_title=game.get("include_title", True),
                    title_text=game.get("title_text"),
                    href=game.get("href"),
                )
            )
        self.serve_listing(page, cards, delay=delay, gate=gate)

    def serve_listing_error(
        self,
        status: int = 503,
        *,
        page: int | None = None,
        body: str = "error",
    ) -> None:
        self.emulator.set_listing_status(status, page=page, body=body)

    def serve_listing_drop(self, page: int) -> None:
        self.emulator.set_listing(page, "", drop=True)

    def serve_game_page(
        self,
        slug: str,
        *,
        title: str | None = None,
        delay: float = 0.0,
        gate: RequestGate | None = None,
        **kwargs,
    ) -> None:
        self.emulator.set_game(
            slug,
            pages.game_page_html(
                slug,
                title or f"Game {slug}",
                **kwargs,
            ),
            delay=delay,
            gate=gate,
        )

    def serve_default_games(self, slugs: Iterable[str], *, delay: float = 0.0) -> None:
        for slug in slugs:
            self.serve_game_page(slug, delay=delay)

    def serve_reviews(
        self,
        slug: str,
        review_type: str,
        reviews: Iterable[dict] = (),
    ) -> None:
        self.emulator.set_reviews(
            slug,
            review_type,
            pages.user_reviews_html(reviews),
        )

    def requests(self) -> list[str]:
        return self.emulator.requests

    def count_requests(self, substring: str) -> int:
        return self.emulator.count_requests(substring)

    def count_listing_page(self, page: int) -> int:
        return self.emulator.count_listing_page(page)

    def wait_for_request(self, substring: str, *, count: int = 1, timeout: float = 5.0) -> bool:
        return self.emulator.wait_for_requests(substring, count=count, timeout=timeout)

    def has_request(self, substring: str) -> bool:
        return bool(self.emulator.requests_matching(substring))

    def today_game_cards(self, dates: list[date], *, prefix: str = "game") -> list[str]:
        cards = []
        for index, value in enumerate(dates):
            slug = f"{prefix}-{index}-{value.isoformat()}"
            cards.append(
                pages.listing_card(
                    slug=slug,
                    title=f"Game {index}",
                    release_date=value,
                )
            )
        return cards
