from __future__ import annotations

import re
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Iterator

from tests.integration.auth.clients.auth_api_client import AuthApiClient
from tests.integration.auth.data.auth_config import (
    TEST_PASSWORD,
    TEST_USERNAME,
    rewrite_auth_config,
)
from web.auth import build_basic_auth_header

_META_CSRF_RE = re.compile(r'<meta name="csrf-token" content="([^"]*)"')


class AuthApiSteps:
    def __init__(self, client: AuthApiClient, config_path: Path) -> None:
        self.client = client
        self.config_path = config_path

    @staticmethod
    def basic_header(username: str = TEST_USERNAME, password: str = TEST_PASSWORD) -> str:
        return build_basic_auth_header(username, password)

    def request(
        self,
        method: str,
        path: str,
        *,
        username: str | None = TEST_USERNAME,
        password: str | None = TEST_PASSWORD,
        authorization: str | None = None,
        csrf_token: str | None = None,
        headers: dict[str, str] | None = None,
        json: Any = None,
    ) -> Any:
        if authorization is None and username is not None:
            authorization = self.basic_header(username, password or "")
        return self.client.request(
            method,
            path,
            authorization=authorization,
            csrf_token=csrf_token,
            headers=headers,
            json=json,
        )

    def get_without_auth(self, path: str) -> Any:
        return self.client.get(path)

    def get_with_auth(
        self,
        path: str,
        *,
        username: str = TEST_USERNAME,
        password: str = TEST_PASSWORD,
    ) -> Any:
        return self.request("GET", path, username=username, password=password)

    def request_with_basic(
        self,
        method: str,
        path: str,
        *,
        username: str,
        password: str,
    ) -> Any:
        return self.request(method, path, username=username, password=password)

    def request_with_authorization(self, method: str, path: str, authorization: str) -> Any:
        return self.request(method, path, authorization=authorization)

    def get_csrf_token(
        self,
        *,
        username: str = TEST_USERNAME,
        password: str = TEST_PASSWORD,
    ) -> str:
        response = self.client.get(
            "/api/auth/csrf",
            authorization=self.basic_header(username, password),
        )
        assert response.status_code == 200, response.text
        token = response.json()["csrf_token"]
        assert token
        return token

    def get_meta_csrf_token(
        self,
        path: str = "/settings",
        *,
        username: str = TEST_USERNAME,
        password: str = TEST_PASSWORD,
    ) -> str:
        response = self.client.get(path, authorization=self.basic_header(username, password))
        assert response.status_code == 200, response.text
        match = _META_CSRF_RE.search(response.text)
        assert match is not None, "meta[name=csrf-token] не найден"
        return match.group(1)

    def post_with_csrf(
        self,
        path: str,
        *,
        token: str | None,
        json: Any = None,
        headers: dict[str, str] | None = None,
    ) -> Any:
        return self.request(
            "POST",
            path,
            username=TEST_USERNAME,
            password=TEST_PASSWORD,
            csrf_token=token,
            headers=headers,
            json=json,
        )

    def request_mutating(
        self,
        method: str,
        path: str,
        *,
        token: str | None = None,
        headers: dict[str, str] | None = None,
        json: Any = None,
    ) -> Any:
        return self.request(
            method,
            path,
            username=TEST_USERNAME,
            password=TEST_PASSWORD,
            csrf_token=token,
            headers=headers,
            json=json,
        )

    @contextmanager
    def open_sse_without_auth(self) -> Iterator[Any]:
        with self.client.stream("GET", "/api/activity/stream") as response:
            yield response

    @contextmanager
    def open_sse_with_auth(self) -> Iterator[Any]:
        with self.client.stream(
            "GET",
            "/api/activity/stream",
            authorization=self.basic_header(),
        ) as response:
            yield response

    def set_password(self, password: str) -> None:
        rewrite_auth_config(self.config_path, password=password)

    def set_csrf_secret(self, secret: str) -> None:
        rewrite_auth_config(self.config_path, csrf_secret=secret)

    def set_auth_fields(self, **fields: Any) -> None:
        rewrite_auth_config(self.config_path, fields=fields)

    def clear_auth_field(self, field: str) -> None:
        rewrite_auth_config(self.config_path, clear_fields=(field,))
