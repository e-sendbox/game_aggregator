from __future__ import annotations

from contextlib import contextmanager
from typing import Any, Iterator

from fastapi.testclient import TestClient


class AuthApiClient:
    """HTTP-клиент к FastAPI для проверок Basic Auth и CSRF."""

    def __init__(self, app: Any) -> None:
        self._client = TestClient(app, raise_server_exceptions=False)

    def request(
        self,
        method: str,
        path: str,
        *,
        authorization: str | None = None,
        csrf_token: str | None = None,
        headers: dict[str, str] | None = None,
        json: Any = None,
        params: dict[str, Any] | None = None,
    ) -> Any:
        request_headers = dict(headers or {})
        if authorization is not None:
            request_headers["Authorization"] = authorization
        if csrf_token is not None:
            request_headers["X-CSRF-Token"] = csrf_token
        return self._client.request(
            method,
            path,
            headers=request_headers,
            json=json,
            params=params,
        )

    def get(self, path: str, **kwargs: Any) -> Any:
        return self.request("GET", path, **kwargs)

    def post(self, path: str, **kwargs: Any) -> Any:
        return self.request("POST", path, **kwargs)

    def put(self, path: str, **kwargs: Any) -> Any:
        return self.request("PUT", path, **kwargs)

    def patch(self, path: str, **kwargs: Any) -> Any:
        return self.request("PATCH", path, **kwargs)

    def delete(self, path: str, **kwargs: Any) -> Any:
        return self.request("DELETE", path, **kwargs)

    @contextmanager
    def stream(
        self,
        method: str,
        path: str,
        *,
        authorization: str | None = None,
        headers: dict[str, str] | None = None,
    ) -> Iterator[Any]:
        request_headers = dict(headers or {})
        if authorization is not None:
            request_headers["Authorization"] = authorization
        with self._client.stream(method, path, headers=request_headers) as response:
            yield response

    def close(self) -> None:
        try:
            self._client.close()
        except Exception:
            pass
