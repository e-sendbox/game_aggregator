from __future__ import annotations

import os

import requests

DEFAULT_LLM_PROVIDER = "opencode_go"
DEFAULT_EMBEDDING_PROVIDER = "jina"


def active_llm(config: dict) -> dict:
    llm = config.get("llm", {})
    provider = llm.get("provider", DEFAULT_LLM_PROVIDER)
    if provider != DEFAULT_LLM_PROVIDER:
        raise ValueError(f"unsupported llm.provider: {provider!r}")
    branch = dict(llm.get(provider, {}))
    branch["provider"] = provider
    branch["base_url"] = str(branch.get("base_url") or "https://opencode.ai/zen/go/v1").rstrip("/")
    branch["model"] = branch.get("model") or "deepseek-v4.1-flash"
    if "temperature" not in branch:
        branch["temperature"] = 0.1
    branch["api_key_env"] = branch.get("api_key_env") or "ZEN_API_KEY"
    return branch


def active_embedding(config: dict) -> dict:
    embedding = config.get("embedding", {})
    provider = embedding.get("provider", DEFAULT_EMBEDDING_PROVIDER)
    if provider != DEFAULT_EMBEDDING_PROVIDER:
        raise ValueError(f"unsupported embedding.provider: {provider!r}")
    branch = dict(embedding.get(provider, {}))
    branch["provider"] = provider
    branch["base_url"] = str(branch.get("base_url") or "https://api.jina.ai/v1").rstrip("/")
    branch["model"] = branch.get("model") or "jina-embeddings-v5-text-small"
    branch["dimensions"] = branch.get("dimensions", 768)
    branch["api_key_env"] = branch.get("api_key_env") or "JINA_API_KEY"
    branch["task_passage"] = branch.get("task_passage") or "retrieval.passage"
    branch["task_query"] = branch.get("task_query") or "retrieval.query"
    return branch


class LLMClient:
    """LLM через OpenAI-совместимый chat completions (OpenCode Zen Go)."""

    def __init__(self, config: dict, logger=None) -> None:
        cfg = active_llm(config)
        llm_cfg = config.get("llm", {})
        self.base_url = cfg["base_url"]
        self.model = cfg["model"]
        self.temperature = float(cfg["temperature"])
        self.timeout = llm_cfg.get("timeout", 120)
        self.prompts_dir = llm_cfg.get("prompts_dir", "prompts")
        self.api_key_env = cfg["api_key_env"]
        self.api_key = os.environ.get(self.api_key_env)
        self.logger = logger

    def _headers(self) -> dict:
        if not self.api_key:
            raise RuntimeError(f"{self.api_key_env} не задан. Установите переменную окружения.")
        return {
            "Authorization": f"Bearer {self.api_key}",
            "Content-Type": "application/json",
        }

    def ping_detailed(self) -> tuple[bool, str]:
        try:
            resp = requests.get(
                f"{self.base_url}/models",
                headers=self._headers(),
                timeout=10,
            )
            resp.raise_for_status()
            ids = [m.get("id", "") for m in resp.json().get("data", [])]
            if self.model in ids:
                return True, ""
            return False, f"модель {self.model} не найдена на сервере"
        except Exception as exc:
            return False, str(exc)

    def ping(self) -> str:
        ok, message = self.ping_detailed()
        if not ok:
            raise RuntimeError(message)
        return self.model

    def chat(self, messages: list[dict]) -> str:
        resp = requests.post(
            f"{self.base_url}/chat/completions",
            headers=self._headers(),
            json={
                "model": self.model,
                "messages": messages,
                "temperature": self.temperature,
                "stream": False,
            },
            timeout=(30, self.timeout),
        )
        resp.raise_for_status()
        try:
            content = resp.json()["choices"][0]["message"]["content"]
        except (KeyError, IndexError, TypeError) as exc:
            raise RuntimeError("LLM вернула неожиданный ответ") from exc
        return content or ""

    def summarize(self, prompt_name: str, game_title: str, game_description: str, comments: str,
                  extra: dict | None = None) -> str:
        prompt_path = os.path.join(self.prompts_dir, prompt_name)
        with open(prompt_path, encoding="utf-8") as fh:
            prompt = fh.read()
        values = {
            "game_title": game_title,
            "game_description": game_description or "нет описания",
            "comments": comments,
        }
        if extra:
            values.update(extra)
        prompt = prompt.format(**values)
        return self.chat([{"role": "user", "content": prompt}]).strip()


class EmbeddingClient:
    """Эмбеддинги Jina AI: POST /embeddings с task passage/query."""

    def __init__(self, config: dict, logger=None) -> None:
        cfg = active_embedding(config)
        embedding_cfg = config.get("embedding", {})
        self.base_url = cfg["base_url"]
        self.model = cfg["model"]
        self.dimensions = int(cfg["dimensions"]) if cfg["dimensions"] else None
        self.task_passage = cfg["task_passage"]
        self.task_query = cfg["task_query"]
        self.timeout = embedding_cfg.get("timeout", 300)
        self.api_key_env = cfg["api_key_env"]
        self.api_key = os.environ.get(self.api_key_env)
        self.logger = logger

    def _headers(self) -> dict:
        if not self.api_key:
            raise RuntimeError(f"{self.api_key_env} не задан. Установите переменную окружения.")
        return {
            "Authorization": f"Bearer {self.api_key}",
            "Content-Type": "application/json",
        }

    def ping_detailed(self) -> tuple[bool, str]:
        try:
            resp = requests.get(
                f"{self.base_url}/models",
                headers=self._headers(),
                timeout=10,
            )
            resp.raise_for_status()
            ids = [m.get("id", "").split("/")[-1] for m in resp.json().get("data", [])]
            if self.model in ids:
                return True, ""
            return False, f"модель {self.model} не найдена на сервере"
        except Exception as exc:
            return False, str(exc)

    def ping(self) -> str:
        ok, message = self.ping_detailed()
        if not ok:
            raise RuntimeError(message)
        return self.model

    def _resolve_task(self, task: str | None) -> str:
        if task in (None, "passage"):
            return self.task_passage
        if task == "query":
            return self.task_query
        return task

    def embed(self, texts: list[str], task: str | None = None) -> list[list[float]]:
        if not texts:
            return []
        payload = {
            "model": self.model,
            "input": texts,
            "task": self._resolve_task(task),
        }
        if self.dimensions:
            payload["dimensions"] = self.dimensions
        resp = requests.post(
            f"{self.base_url}/embeddings",
            headers=self._headers(),
            json=payload,
            timeout=(30, self.timeout),
        )
        resp.raise_for_status()
        data = resp.json().get("data", [])
        return [item["embedding"] for item in sorted(data, key=lambda item: item.get("index", 0))]


def create_llm_client(config: dict, logger=None) -> LLMClient:
    return LLMClient(config, logger)


def create_embedding_client(config: dict, logger=None) -> EmbeddingClient:
    return EmbeddingClient(config, logger)
