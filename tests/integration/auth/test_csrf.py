from __future__ import annotations

import pytest
from qase.pytest import qase

from tests.integration.auth.data.auth_routes import FOREIGN_ORIGINS, FOREIGN_REFERERS

pytestmark = [pytest.mark.integration, pytest.mark.auth]

OWN_HOST = "testserver"
OWN_ORIGIN = f"http://{OWN_HOST}"
OWN_REFERER = f"http://{OWN_HOST}/settings"
EMPTY_LETSPLAY_PAYLOAD = {"game_ids": []}


@qase.id(235)
def test_t016_csrf_token_matches_html_meta(auth_api_steps):
    token = auth_api_steps.get_csrf_token()
    meta_token = auth_api_steps.get_meta_csrf_token("/settings")
    assert token
    assert meta_token == token


@qase.id(236)
def test_t017_post_with_valid_csrf_passes_middleware(auth_api_steps):
    token = auth_api_steps.get_csrf_token()
    response = auth_api_steps.post_with_csrf(
        "/api/letsplay/run",
        token=token,
        json=EMPTY_LETSPLAY_PAYLOAD,
    )
    assert response.status_code == 400
    assert response.json()["message"] == "Не выбрано ни одной игры"


@qase.id(237)
def test_t018_post_without_csrf_returns_403(auth_api_steps):
    response = auth_api_steps.request_mutating("POST", "/api/auth/csrf")
    assert response.status_code == 403
    assert response.json()["detail"] == "Invalid CSRF token"


@qase.id(238)
def test_t019_post_with_invalid_csrf_returns_403(auth_api_steps):
    response = auth_api_steps.post_with_csrf(
        "/api/auth/csrf",
        token="invalid-csrf-token",
    )
    assert response.status_code == 403
    assert response.json()["detail"] == "Invalid CSRF token"


@qase.id(239)
def test_t020_put_patch_delete_without_csrf_return_403(auth_api_steps):
    for method in ("PUT", "PATCH", "DELETE"):
        response = auth_api_steps.request_mutating(method, "/api/auth/csrf")
        assert response.status_code == 403, (method, response.text)


@qase.id(240)
def test_t021_put_patch_delete_with_valid_csrf_pass_middleware(auth_api_steps):
    token = auth_api_steps.get_csrf_token()
    for method in ("PUT", "PATCH", "DELETE"):
        response = auth_api_steps.request_mutating(
            method,
            "/api/auth/csrf",
            token=token,
        )
        assert response.status_code == 405, (method, response.text)


@qase.id(241)
def test_t022_post_with_own_origin_passes(auth_api_steps):
    token = auth_api_steps.get_csrf_token()
    response = auth_api_steps.post_with_csrf(
        "/api/letsplay/run",
        token=token,
        json=EMPTY_LETSPLAY_PAYLOAD,
        headers={"Origin": OWN_ORIGIN},
    )
    assert response.status_code == 400


@qase.id(242)
def test_t023_post_with_foreign_origin_or_null_returns_403(auth_api_steps):
    token = auth_api_steps.get_csrf_token()
    for origin in FOREIGN_ORIGINS:
        response = auth_api_steps.post_with_csrf(
            "/api/letsplay/run",
            token=token,
            json=EMPTY_LETSPLAY_PAYLOAD,
            headers={"Origin": origin},
        )
        assert response.status_code == 403, (origin, response.text)


@qase.id(243)
def test_t024_post_with_own_referer_without_origin_passes(auth_api_steps):
    token = auth_api_steps.get_csrf_token()
    response = auth_api_steps.post_with_csrf(
        "/api/letsplay/run",
        token=token,
        json=EMPTY_LETSPLAY_PAYLOAD,
        headers={"Referer": OWN_REFERER},
    )
    assert response.status_code == 400


@qase.id(244)
def test_t025_post_with_foreign_referer_returns_403(auth_api_steps):
    token = auth_api_steps.get_csrf_token()
    for referer in FOREIGN_REFERERS:
        response = auth_api_steps.post_with_csrf(
            "/api/letsplay/run",
            token=token,
            json=EMPTY_LETSPLAY_PAYLOAD,
            headers={"Referer": referer},
        )
        assert response.status_code == 403, (referer, response.text)


@qase.id(245)
def test_t026_post_with_valid_csrf_without_origin_and_referer_passes(auth_api_steps):
    token = auth_api_steps.get_csrf_token()
    response = auth_api_steps.post_with_csrf(
        "/api/letsplay/run",
        token=token,
        json=EMPTY_LETSPLAY_PAYLOAD,
    )
    assert response.status_code == 400
