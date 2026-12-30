from __future__ import annotations

import pathlib
from types import SimpleNamespace

from jinja2 import Environment, FileSystemLoader

TEMPLATES = pathlib.Path(__file__).resolve().parents[3] / "web" / "templates"


def _render_game_card() -> str:
    env = Environment(loader=FileSystemLoader(TEMPLATES))
    env.globals["static_ver"] = lambda: "test"
    env.globals["csrf_token"] = lambda: "test-token"
    game = SimpleNamespace(
        id=1,
        slug="mirror-game",
        title="Mirror Game",
        developer=None,
        description=None,
        cover_url=None,
        url="https://old.example/game/mirror-game/",
    )
    return env.get_template("game_card.html").render(
        game=game,
        param=None,
        platforms=[],
        platform_rows=[],
        comments_count=0,
        related_ids=[],
        letsplay=None,
        metacritic_url="https://mirror.example/game/mirror-game/",
        user_reviews_url="https://mirror.example/game/mirror-game/user-reviews/",
        critic_reviews_url="https://mirror.example/game/mirror-game/critic-reviews/",
        metascore_class="score-tbd",
        userscore_class="score-tbd",
    )


def test_game_card_uses_passed_urls():
    """Проверяет: карточка берёт внешние ссылки из контекста, а не из литералов."""
    html = _render_game_card()
    assert "https://mirror.example/game/mirror-game/" in html
    assert "https://mirror.example/game/mirror-game/user-reviews/" in html
    assert "https://mirror.example/game/mirror-game/critic-reviews/" in html
    assert "metacritic.com" not in html


def test_settings_template_has_no_llm_section():
    """Проверяет: секция LLM и её поля удалены из интерфейса настроек."""
    text = (TEMPLATES / "settings.html").read_text(encoding="utf-8")
    assert "Настройки LLM" not in text
    assert "ollama-key" not in text
    assert "ollama-model" not in text
    assert 'id="save-settings-btn"' in text
    assert 'id="check-llm-btn"' in text
    assert "Проверить соединение" in text
    assert 'id="days-back"' in text
    assert 'id="analyze-limit"' in text
    assert 'id="letsplay-months"' in text
    assert 'id="telemetry-status"' in text
    assert "activity.log" not in text


def test_run_mode_template_uses_research_instead_of_check():
    """Проверяет: обычный запуск использует значение research, а не check."""
    text = (TEMPLATES / "base.html").read_text(encoding="utf-8")
    assert 'name="run-mode" value="research"' in text
    assert 'name="run-mode" value="reset"' in text
    assert 'value="check"' not in text
