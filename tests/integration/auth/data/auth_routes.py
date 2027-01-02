from __future__ import annotations

from tests.integration.auth.data.auth_config import TEST_REALM

HTML_ROUTES = ("/", "/settings")
API_ROUTES = ("/api/auth/csrf", "/api/run/active", "/api/bell")
SSE_ROUTE = "/api/activity/stream"
STATIC_ROUTE = "/static/js/app.js"
DOCS_ROUTES = ("/docs", "/openapi.json")
OPENAPI_ASYNC_PATH = SSE_ROUTE

INVALID_SCHEMES = ("Bearer some-token", "Basic", "Digest username=test")
BROKEN_BASE64 = "Basic !!!not-valid-base64!!!"
FOREIGN_ORIGINS = ("http://evil.example", "http://testserver:9999", "null")
FOREIGN_REFERERS = ("http://evil.example/page", "http://testserver:9999/settings")


def expected_www_authenticate() -> str:
    return f'Basic realm="{TEST_REALM}", charset="UTF-8"'
