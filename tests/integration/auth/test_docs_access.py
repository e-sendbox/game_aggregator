from __future__ import annotations

import pytest
from qase.pytest import qase

from tests.integration.auth.data.auth_routes import (
    DOCS_ROUTES,
    OPENAPI_ASYNC_PATH,
    SSE_ROUTE,
)

pytestmark = [pytest.mark.integration, pytest.mark.auth]


@qase.id(225)
def test_t005_docs_are_public_and_contain_async_sse_route(auth_api_steps):
    for path in DOCS_ROUTES:
        response = auth_api_steps.get_without_auth(path)
        assert response.status_code == 200, (path, response.text)

    schema = auth_api_steps.get_without_auth("/openapi.json").json()
    assert OPENAPI_ASYNC_PATH in schema["paths"]
    assert "get" in schema["paths"][OPENAPI_ASYNC_PATH]

    sse = auth_api_steps.get_without_auth(SSE_ROUTE)
    assert sse.status_code == 401
