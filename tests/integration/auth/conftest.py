from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable

import pytest

from tests.integration.auth.clients.auth_api_client import AuthApiClient
from tests.integration.auth.clients.auth_stubs import IdleRunRegistry
from tests.integration.auth.clients.auth_ui_browser import (
    AuthBrowser,
    EphemeralAuthServer,
)
from tests.integration.auth.data.auth_config import (
    TEST_PASSWORD,
    TEST_USERNAME,
    build_auth_config,
)
from tests.integration.auth.steps.auth_api_steps import AuthApiSteps
from tests.integration.auth.steps.auth_ui_steps import AuthUiSteps


@dataclass
class AuthEnvironment:
    config: dict[str, Any]
    config_path: Path
    app_module: Any
    context: Any


def pytest_collection_modifyitems(config, items):
    for item in items:
        if "tests/integration/auth" in str(item.fspath):
            item.add_marker(pytest.mark.auth)


@pytest.fixture
def auth_env(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> AuthEnvironment:
    from web import app as app_module

    config = build_auth_config(tmp_path)
    config_path = Path(config["_config_path"])
    context = app_module.WebContext(config)
    context.db.init_schema()
    monkeypatch.setattr(app_module, "CONFIG_PATH", str(config_path))
    monkeypatch.setattr(app_module, "_web_context", context)
    monkeypatch.setattr(app_module, "_run_registry", IdleRunRegistry())
    monkeypatch.setattr(app_module, "_consumer_service", None)
    monkeypatch.setattr(app_module, "_scheduler", None)
    try:
        yield AuthEnvironment(
            config=config,
            config_path=config_path,
            app_module=app_module,
            context=context,
        )
    finally:
        try:
            app_module.activity_broadcaster._subscribers.clear()
        except Exception:
            pass
        try:
            context.close()
        except Exception:
            pass
        try:
            context.db.engine.dispose()
        except Exception:
            pass


@pytest.fixture
def auth_api_client(auth_env: AuthEnvironment) -> Any:
    client = AuthApiClient(auth_env.app_module.app)
    try:
        yield client
    finally:
        client.close()


@pytest.fixture
def auth_api_steps(
    auth_api_client: AuthApiClient,
    auth_env: AuthEnvironment,
) -> AuthApiSteps:
    return AuthApiSteps(auth_api_client, auth_env.config_path)


@pytest.fixture
def ui_steps_factory(auth_env: AuthEnvironment) -> Callable[..., AuthUiSteps]:
    server = EphemeralAuthServer(auth_env.app_module.app)
    server.start()
    browsers: list[AuthBrowser] = []

    def make_steps(*, with_credentials: bool = True) -> AuthUiSteps:
        credentials = (
            {"username": TEST_USERNAME, "password": TEST_PASSWORD}
            if with_credentials
            else None
        )
        browser = AuthBrowser(server.url, http_credentials=credentials).start()
        browsers.append(browser)
        return AuthUiSteps(browser)

    try:
        yield make_steps
    finally:
        for browser in reversed(browsers):
            browser.close()
        server.stop()
