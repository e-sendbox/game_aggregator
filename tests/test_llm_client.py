from __future__ import annotations

import pytest

from src.clients.llm_client import (
    active_embedding,
    active_llm,
    create_embedding_client,
    create_llm_client,
)


def test_active_branches_have_defaults():
    """Без явных провайдеров подставляются Zen Go и Jina."""
    assert active_llm({})["model"] == "deepseek-v4.1-flash"
    assert active_llm({})["api_key_env"] == "ZEN_API_KEY"
    assert active_embedding({})["model"] == "jina-embeddings-v5-text-small"
    assert active_embedding({})["api_key_env"] == "JINA_API_KEY"


def test_unsupported_providers_rejected():
    with pytest.raises(ValueError, match="llm.provider"):
        active_llm({"llm": {"provider": "ollama"}})
    with pytest.raises(ValueError, match="embedding.provider"):
        active_embedding({"embedding": {"provider": "ollama"}})


def test_api_keys_read_from_env(config, monkeypatch):
    """Ключи берутся из env по именам api_key_env."""
    monkeypatch.setenv("ZEN_API_KEY", "zen-test-key")
    monkeypatch.setenv("JINA_API_KEY", "jina-test-key")
    assert create_llm_client(config).api_key == "zen-test-key"
    assert create_embedding_client(config).api_key == "jina-test-key"


def test_missing_keys_name_env_without_values(config, monkeypatch):
    """Ошибка отсутствующего ключа называет переменную и не содержит значения."""
    monkeypatch.delenv("ZEN_API_KEY", raising=False)
    monkeypatch.delenv("JINA_API_KEY", raising=False)
    llm = create_llm_client(config)
    embedding = create_embedding_client(config)
    with pytest.raises(RuntimeError, match="ZEN_API_KEY"):
        llm.chat([{"role": "user", "content": "hi"}])
    with pytest.raises(RuntimeError, match="JINA_API_KEY"):
        embedding.embed(["hi"])


def test_llm_chat_payload(config, monkeypatch):
    """Zen получает OpenAI-совместимый chat completions payload."""
    monkeypatch.setenv("ZEN_API_KEY", "dummy")
    captured = {}

    class FakeResponse:
        def raise_for_status(self):
            pass

        def json(self):
            return {"choices": [{"message": {"content": "ok"}}]}

    def fake_post(url, headers=None, json=None, timeout=None):
        captured.update(url=url, headers=headers, payload=json, timeout=timeout)
        return FakeResponse()

    monkeypatch.setattr("src.clients.llm_client.requests.post", fake_post)
    client = create_llm_client(config)

    assert client.chat([{"role": "user", "content": "hi"}]) == "ok"
    assert captured["url"] == "https://zen.test/v1/chat/completions"
    assert captured["payload"] == {
        "model": "test-model",
        "messages": [{"role": "user", "content": "hi"}],
        "temperature": 0.1,
        "stream": False,
    }
    assert captured["headers"]["Authorization"] == "Bearer dummy"


def test_llm_summarize_formats_prompt(config, monkeypatch):
    """summarize подставляет игру, описание и комментарии в промпт."""
    monkeypatch.setenv("ZEN_API_KEY", "dummy")
    client = create_llm_client(config)
    captured = {}

    def fake_chat(messages):
        captured["messages"] = messages
        return " summary "

    client.chat = fake_chat
    result = client.summarize("analyze_batch.txt", "Test Game", "Test Description", "Test Comment")

    assert result == "summary"
    prompt = captured["messages"][0]["content"]
    assert "Test Game" in prompt
    assert "Test Description" in prompt
    assert "Test Comment" in prompt


def test_embedding_payload_and_index_order(config, monkeypatch):
    """Jina получает task/dimensions и возвращает векторы в порядке index."""
    monkeypatch.setenv("JINA_API_KEY", "dummy")
    captured = {}

    class FakeResponse:
        def raise_for_status(self):
            pass

        def json(self):
            return {"data": [
                {"embedding": [2.0], "index": 1},
                {"embedding": [1.0], "index": 0},
            ]}

    def fake_post(url, headers=None, json=None, timeout=None):
        captured.update(url=url, headers=headers, payload=json, timeout=timeout)
        return FakeResponse()

    monkeypatch.setattr("src.clients.llm_client.requests.post", fake_post)
    client = create_embedding_client(config)

    assert client.embed(["first", "second"], task="query") == [[1.0], [2.0]]
    assert captured["url"] == "https://jina.test/v1/embeddings"
    assert captured["payload"]["model"] == "test-embedding"
    assert captured["payload"]["task"] == "retrieval.query"
    assert captured["payload"]["dimensions"] == 768
    assert captured["headers"]["Authorization"] == "Bearer dummy"


def test_ping_detailed_checks_models(config, monkeypatch):
    monkeypatch.setenv("ZEN_API_KEY", "dummy")
    monkeypatch.setenv("JINA_API_KEY", "dummy")

    class FakeResponse:
        def __init__(self, ids):
            self.ids = ids

        def raise_for_status(self):
            pass

        def json(self):
            return {"data": [{"id": item} for item in self.ids]}

    def fake_get(url, headers=None, timeout=None):
        if "zen.test" in url:
            return FakeResponse(["test-model"])
        return FakeResponse(["jina-ai/test-embedding"])

    monkeypatch.setattr("src.clients.llm_client.requests.get", fake_get)
    assert create_llm_client(config).ping_detailed() == (True, "")
    assert create_embedding_client(config).ping_detailed() == (True, "")
