from __future__ import annotations

import asyncio

from src.clients import playwright_client as module
from src.clients.playwright_client import PlaywrightClient


class FakeBrowser:
    def __init__(self) -> None:
        self.closed = False

    async def close(self) -> None:
        self.closed = True


class FakeLocator:
    def __init__(self, page: "FakePage", selector: str, **kwargs) -> None:
        self.page = page
        self.selector = selector
        self.kwargs = kwargs
        self.first = self

    async def click(self, timeout: float | None = None) -> None:
        self.page.events.append(
            ("click", self.selector, self.kwargs, timeout)
        )

    async def count(self) -> int:
        if self.selector == "#onetrust-consent-sdk":
            self.page.events.append(("count", self.selector))
            return 0
        raise AssertionError(f"count() must not be used for {self.selector}")

    async def evaluate_all(self, expression: str, arg=None):
        self.page.events.append(
            ("evaluate_all", self.selector, expression, arg)
        )
        if isinstance(arg, int):
            return list(self.page.card_htmls[:arg])
        return list(self.page.card_htmls)

    async def nth(self, index: int):
        raise AssertionError("nth() must not be used")

    async def evaluate(self, expression: str):
        raise AssertionError("evaluate() must not be used")

    async def is_visible(self) -> bool:
        return False


class FakePage:
    def __init__(self, card_htmls: list[str]) -> None:
        self.card_htmls = card_htmls
        self.events: list[tuple] = []
        self.wait_timeouts: list[float] = []
        self.wait_for_function_calls: list[dict] = []

    def locator(self, selector: str, **kwargs) -> FakeLocator:
        self.events.append(("locator", selector, kwargs))
        return FakeLocator(self, selector, **kwargs)

    async def wait_for_timeout(self, ms: float) -> None:
        self.wait_timeouts.append(ms)

    async def wait_for_function(
        self,
        expression: str,
        arg=None,
        timeout: float | None = None,
    ) -> bool:
        self.wait_for_function_calls.append({
            "expression": expression,
            "arg": arg,
            "timeout": timeout,
        })
        return True


class FakePlaywrightContext:
    async def __aenter__(self):
        return object()

    async def __aexit__(self, exc_type, exc, tb) -> bool:
        return False


def _make_client(monkeypatch, page: FakePage):
    browser = FakeBrowser()
    client = PlaywrightClient(
        {"http": {"user_agent": "test-agent", "timeout": 30}},
        logger=None,
    )

    async def fake_open_page(p, url: str):
        page.opened_url = url
        return browser, page

    monkeypatch.setattr(client, "_open_page", fake_open_page)
    monkeypatch.setattr(module, "async_playwright", lambda: FakePlaywrightContext())
    return client, browser


def test_get_reviews_waits_for_platform_state_and_reads_cards_atomically(
    monkeypatch,
):
    page = FakePage(["<card-1>", "<card-2>", "<card-3>"])
    client, browser = _make_client(monkeypatch, page)

    html = asyncio.run(
        client.get_reviews(
            "https://www.metacritic.com/game/test/user-reviews/",
            "Xbox Series X",
            2,
        )
    )

    assert html == "<card-1>\n<card-2>\n"
    assert page.wait_timeouts == [500]
    assert len(page.wait_for_function_calls) == 1
    wait_call = page.wait_for_function_calls[0]
    assert wait_call["arg"] == "Xbox Series X"
    assert wait_call["timeout"] == 30000
    assert "review-platform" in wait_call["expression"]
    assert "dropdown-v2-trigger" in wait_call["expression"]

    evaluate_calls = [e for e in page.events if e[0] == "evaluate_all"]
    assert len(evaluate_calls) == 1
    _, selector, expression, limit = evaluate_calls[0]
    assert selector == '[data-testid="review-card"]'
    assert "outerHTML" in expression
    assert limit == 2

    option_clicks = [
        event for event in page.events
        if event[0] == "click"
        and event[1] == '[data-testid="dropdown-v2-option"]'
    ]
    assert option_clicks
    assert option_clicks[0][2] == {"has_text": "Xbox Series X"}
    assert browser.closed is True


def test_get_reviews_returns_empty_string_when_no_cards(monkeypatch):
    page = FakePage([])
    client, browser = _make_client(monkeypatch, page)

    html = asyncio.run(
        client.get_reviews(
            "https://www.metacritic.com/game/test/user-reviews/",
            "PlayStation 4",
            20,
        )
    )

    assert html == ""
    assert page.wait_timeouts == [500]
    wait_call = page.wait_for_function_calls[0]
    assert wait_call["arg"] == "PlayStation 4"
    evaluate_calls = [e for e in page.events if e[0] == "evaluate_all"]
    assert len(evaluate_calls) == 1
    assert evaluate_calls[0][3] == 20
    assert browser.closed is True
