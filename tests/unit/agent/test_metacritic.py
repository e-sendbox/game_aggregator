from __future__ import annotations

import pytest

from src.clients.metacritic import MetacriticClient


def _config_with_url(config: dict, list_url: str) -> dict:
    return {**config, "research": {**config["research"], "list_url": list_url}}


def test_base_url_is_origin(config, logger):
    """list_url с любым путём даёт origin сайта, а не часть пути."""
    client = MetacriticClient(
        _config_with_url(config, "https://mirror.example:8443/browse/game/all/all/all-time/new/"),
        logger,
    )
    assert client.base_url == "https://mirror.example:8443"


def test_game_and_review_urls(config, logger):
    """Карточка и отзывы строятся от текущего домена."""
    client = MetacriticClient(
        _config_with_url(config, "https://mirror.example/browse/game/all/all/all-time/new/"),
        logger,
    )
    assert client.game_url("some-game") == "https://mirror.example/game/some-game/"
    assert client.review_url("some-game", "user") == "https://mirror.example/game/some-game/user-reviews/"
    assert client.review_url("some-game", "critic") == "https://mirror.example/game/some-game/critic-reviews/"


def test_invalid_list_url_raises(config, logger):
    """Битый list_url падает сразу с понятной ошибкой."""
    with pytest.raises(ValueError, match="research.list_url"):
        MetacriticClient(_config_with_url(config, "metacritic.com/browse/game/"), logger)


def test_get_slow_uses_request_attempts(config, logger, monkeypatch):
    import requests

    test_config = {
        **config,
        "http": {**config["http"], "request_attempts": 2, "pause_between_requests": 0},
    }
    calls: list[str] = []

    def failing_get(url, **kwargs):
        calls.append(url)
        raise requests.ConnectionError("network down")

    monkeypatch.setattr("src.clients.metacritic.requests.get", failing_get)
    client = MetacriticClient(test_config, logger)

    with pytest.raises(RuntimeError, match="failed after 2 attempts"):
        client.get_slow("https://www.metacritic.com/game/")

    assert calls == [
        "https://www.metacritic.com/game/",
        "https://www.metacritic.com/game/",
    ]
