from __future__ import annotations

import pytest
from qase.pytest import qase

from tests.integration.auth.data.auth_config import (
    COLON_PASSWORD,
    TEST_PASSWORD,
    TEST_USERNAME,
)
from tests.integration.auth.data.auth_routes import (
    API_ROUTES,
    BROKEN_BASE64,
    HTML_ROUTES,
    INVALID_SCHEMES,
    SSE_ROUTE,
    STATIC_ROUTE,
    expected_www_authenticate,
)

pytestmark = [pytest.mark.integration, pytest.mark.auth]


def _assert_unauthorized(response) -> None:
    assert response.status_code == 401
    assert response.headers["www-authenticate"] == expected_www_authenticate()


@qase.id(221)
def test_t001_html_routes_without_basic_auth(auth_api_steps):
    for path in HTML_ROUTES:
        _assert_unauthorized(auth_api_steps.get_without_auth(path))


@qase.id(222)
def test_t002_api_routes_without_basic_auth(auth_api_steps):
    for path in API_ROUTES:
        _assert_unauthorized(auth_api_steps.get_without_auth(path))


@qase.id(223)
def test_t003_sse_without_basic_auth(auth_api_steps):
    _assert_unauthorized(auth_api_steps.get_without_auth(SSE_ROUTE))


@qase.id(224)
def test_t004_static_without_basic_auth(auth_api_steps):
    _assert_unauthorized(auth_api_steps.get_without_auth(STATIC_ROUTE))


@qase.id(226)
def test_t006_wrong_login_returns_401(auth_api_steps):
    response = auth_api_steps.request_with_basic(
        "GET",
        "/settings",
        username="wrong-user",
        password=TEST_PASSWORD,
    )
    _assert_unauthorized(response)


@qase.id(227)
def test_t007_wrong_password_returns_401(auth_api_steps):
    response = auth_api_steps.request_with_basic(
        "GET",
        "/settings",
        username=TEST_USERNAME,
        password="wrong-password",
    )
    _assert_unauthorized(response)


@qase.id(228)
def test_t008_invalid_authorization_scheme_returns_401(auth_api_steps):
    for authorization in INVALID_SCHEMES:
        response = auth_api_steps.request_with_authorization(
            "GET", "/settings", authorization
        )
        _assert_unauthorized(response)


@qase.id(229)
def test_t009_broken_base64_returns_401(auth_api_steps):
    response = auth_api_steps.request_with_authorization(
        "GET", "/settings", BROKEN_BASE64
    )
    _assert_unauthorized(response)


@qase.id(230)
def test_t010_html_routes_with_valid_basic_auth(auth_api_steps):
    for path in HTML_ROUTES:
        response = auth_api_steps.get_with_auth(path)
        assert response.status_code == 200, (path, response.text)


@qase.id(231)
def test_t011_api_routes_with_valid_basic_auth(auth_api_steps):
    for path in API_ROUTES:
        response = auth_api_steps.get_with_auth(path)
        assert response.status_code == 200, (path, response.text)


@qase.id(232)
def test_t012_sse_with_valid_basic_auth(auth_api_steps):
    with auth_api_steps.open_sse_with_auth() as response:
        assert response.status_code == 200
        assert response.headers["content-type"].startswith("text/event-stream")


@qase.id(233)
def test_t013_static_with_valid_basic_auth(auth_api_steps):
    response = auth_api_steps.get_with_auth(STATIC_ROUTE)
    assert response.status_code == 200
    assert "apiFetch" in response.text


@qase.id(234)
def test_t015_password_with_colon_authorizes(auth_api_steps):
    auth_api_steps.set_password(COLON_PASSWORD)
    response = auth_api_steps.get_with_auth(
        "/settings",
        password=COLON_PASSWORD,
    )
    assert response.status_code == 200, response.text
