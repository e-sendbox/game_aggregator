from __future__ import annotations

import pytest
from qase.pytest import qase

from tests.integration.auth.data.auth_config import (
    NEW_CSRF_SECRET,
    NEW_PASSWORD,
    TEST_CSRF_SECRET,
    TEST_PASSWORD,
    TEST_PASSWORD_HASH,
    TEST_USERNAME,
)
from tests.integration.auth.data.auth_routes import expected_www_authenticate

pytestmark = [pytest.mark.integration, pytest.mark.auth]


@qase.id(250)
def test_t031_password_change_invalidates_old_and_accepts_new(auth_api_steps):
    assert auth_api_steps.get_with_auth("/settings").status_code == 200
    auth_api_steps.set_password(NEW_PASSWORD)

    old_response = auth_api_steps.get_with_auth("/settings", password=TEST_PASSWORD)
    assert old_response.status_code == 401
    assert old_response.headers["www-authenticate"] == expected_www_authenticate()

    new_response = auth_api_steps.get_with_auth("/settings", password=NEW_PASSWORD)
    assert new_response.status_code == 200


@qase.id(251)
def test_t032_csrf_secret_change_invalidates_old_token_and_accepts_new(auth_api_steps):
    old_token = auth_api_steps.get_csrf_token()
    assert auth_api_steps.post_with_csrf(
        "/api/letsplay/run",
        token=old_token,
        json={"game_ids": []},
    ).status_code == 400

    auth_api_steps.set_csrf_secret(NEW_CSRF_SECRET)
    old_response = auth_api_steps.post_with_csrf(
        "/api/letsplay/run",
        token=old_token,
        json={"game_ids": []},
    )
    assert old_response.status_code == 403
    assert old_response.json()["detail"] == "Invalid CSRF token"

    new_token = auth_api_steps.get_csrf_token()
    assert new_token != old_token
    new_response = auth_api_steps.post_with_csrf(
        "/api/letsplay/run",
        token=new_token,
        json={"game_ids": []},
    )
    assert new_response.status_code == 400


@qase.id(252)
def test_t033_removing_authorization_header_closes_access(auth_api_steps):
    assert auth_api_steps.get_with_auth("/settings").status_code == 200
    response = auth_api_steps.get_without_auth("/settings")
    assert response.status_code == 401
    assert response.headers["www-authenticate"] == expected_www_authenticate()


@qase.id(253)
def test_t034_server_side_removal_of_credentials_fails_closed(auth_api_steps):
    for field in ("username", "password_hash"):
        auth_api_steps.set_auth_fields(
            username=TEST_USERNAME,
            password_hash=TEST_PASSWORD_HASH,
        )
        assert auth_api_steps.get_with_auth("/settings").status_code == 200
        auth_api_steps.clear_auth_field(field)
        response = auth_api_steps.get_with_auth("/settings")
        assert response.status_code == 503
        assert response.json()["detail"] == "Authentication configuration error"


@qase.id(254)
def test_t035_server_side_removal_of_csrf_secret_fails_closed(auth_api_steps):
    token = auth_api_steps.get_csrf_token()
    assert auth_api_steps.post_with_csrf(
        "/api/letsplay/run",
        token=token,
        json={"game_ids": []},
    ).status_code == 400

    auth_api_steps.clear_auth_field("csrf_secret")
    response = auth_api_steps.post_with_csrf(
        "/api/letsplay/run",
        token=token,
        json={"game_ids": []},
    )
    assert response.status_code == 503
    assert response.json()["detail"] == "Authentication configuration error"
