from __future__ import annotations

import socket
import time
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from src.clients.metacritic import MetacriticClient
from src.clients.redis import RedisConfig, RedisStreamClient
from src.db import Database
from src.processors.site_researcher import SiteResearcher
from src.services.researcher_service import ResearcherService
from src.services.run_registry import RunRegistry
from src.utils.logger import RunLogger
from tests.integration.new_game.clients.api_client import ApiTestClient
from tests.integration.new_game.clients.db_reader import DbReader
from tests.integration.new_game.clients.external_stubs import (
    apply_stubs_to_site,
    make_stubs,
)
from tests.integration.new_game.clients.metacritic_emulator import (
    MetacriticEmulator,
    RequestGate,
)
from tests.integration.new_game.clients.redis_admin import (
    RedisAdmin,
    RedisTestService,
)
from tests.integration.new_game.clients.redis_fault_proxy import RedisFaultProxy
from tests.integration.new_game.clients.ui_browser import (
    EphemeralServer,
    UiBrowser,
)
from tests.integration.new_game.clients.worker_runner import (
    SwitchablePopen,
    WorkerRunner,
)
from tests.integration.new_game.data.config_factory import (
    TEST_AUTH_PASSWORD,
    TEST_AUTH_USERNAME,
    build_new_game_config,
    save_config,
    write_config_file,
)
from tests.integration.new_game.steps.api_steps import ApiSteps
from tests.integration.new_game.steps.collect_steps import CollectSteps
from tests.integration.new_game.steps.db_steps import DbSteps
from tests.integration.new_game.steps.emulator_steps import EmulatorSteps
from tests.integration.new_game.steps.redis_steps import RedisSteps
from tests.integration.new_game.steps.ui_steps import UiSteps
from tests.integration.new_game.steps.worker_steps import WorkerSteps


REDIS_TEST_URL = "redis://127.0.0.1:6380/15"


def pytest_collection_modifyitems(config, items):
    for item in items:
        if "tests/integration/new_game" in str(item.fspath):
            item.add_marker(pytest.mark.integration)
            item.add_marker(pytest.mark.new_game)


@pytest.fixture(scope="session")
def redis_test_url() -> str:
    import os

    return os.environ.get("NEW_GAME_REDIS_URL", REDIS_TEST_URL)


@pytest.fixture
def redis_service(redis_test_url: str) -> RedisTestService:
    service = RedisTestService(redis_test_url)
    service.ensure_running()
    return service


@pytest.fixture
def redis_admin(redis_test_url: str) -> RedisAdmin:
    return RedisAdmin(redis_test_url)


@pytest.fixture(autouse=True)
def clean_redis(redis_service: RedisTestService, redis_admin: RedisAdmin):
    redis_service.ensure_running()
    redis_admin.flush()
    try:
        yield redis_admin
    finally:
        redis_service.ensure_running()
        redis_admin.flush()


@pytest.fixture
def redis_fault_proxy(redis_test_url: str) -> RedisFaultProxy:
    proxy = RedisFaultProxy(redis_test_url)
    proxy.start()
    try:
        yield proxy
    finally:
        proxy.stop()


@pytest.fixture
def redis_gate(redis_fault_proxy: RedisFaultProxy):
    return redis_fault_proxy.controller


@pytest.fixture
def emulator_server() -> MetacriticEmulator:
    emulator = MetacriticEmulator()
    emulator.start()
    try:
        yield emulator
    finally:
        emulator.stop()


@pytest.fixture
def emulator(emulator_server: MetacriticEmulator) -> EmulatorSteps:
    return EmulatorSteps(emulator_server)


@pytest.fixture
def emulator_gate():
    return RequestGate


@pytest.fixture
def temp_db(tmp_path: Path) -> Database:
    database = Database(f"sqlite:///{(tmp_path / 'new_game.db').as_posix()}")
    database.init_schema()
    try:
        yield database
    finally:
        database.engine.dispose()


@pytest.fixture
def make_new_game_config(
    tmp_path: Path,
    emulator_server: MetacriticEmulator,
    redis_test_url: str,
):
    counter = {"value": 0}

    def factory(**overrides: Any) -> dict[str, Any]:
        counter["value"] += 1
        config_path = tmp_path / f"config-{counter['value']}.yaml"
        db_path = overrides.pop("db_path", tmp_path / "new_game.db")
        log_dir = overrides.pop("log_dir", tmp_path / "logs")
        redis_url = overrides.pop("redis_url", redis_test_url)
        emulator_url = overrides.pop("emulator_url", emulator_server.base_url)
        config = build_new_game_config(
            emulator_url=emulator_url,
            db_path=db_path,
            redis_url=redis_url,
            log_dir=log_dir,
            config_path=config_path,
            **overrides,
        )
        write_config_file(config_path, config)
        return config

    return factory


@pytest.fixture
def new_game_config(make_new_game_config) -> dict[str, Any]:
    return make_new_game_config()


@pytest.fixture
def config_path(new_game_config: dict[str, Any]) -> Path:
    return Path(new_game_config["_config_path"])


@pytest.fixture
def external_stubs() -> dict[str, Any]:
    return make_stubs()


def _instrument_logger(rl: Any) -> None:
    events: list[tuple[str, dict]] = []
    errors: list[str] = []
    infos: list[str] = []
    original_emit = rl.emit_event
    original_error = rl.error
    original_info = rl.info

    def emit(event_type: str, **kwargs: Any):
        events.append((event_type, kwargs))
        return original_emit(event_type, **kwargs)

    def error(message: str, **kwargs: Any):
        errors.append(message)
        return original_error(message, **kwargs)

    def info(message: str):
        infos.append(message)
        return original_info(message)

    rl.events = events
    rl.errors = errors
    rl.infos = infos
    rl.emit_event = emit
    rl.error = error
    rl.info = info


@pytest.fixture
def researcher_service(
    new_game_config: dict[str, Any],
    temp_db: Database,
    external_stubs: dict[str, Any],
):
    config = new_game_config
    rl = RunLogger(
        config["logging"]["dir"],
        config["logging"]["access_file"],
        config["logging"]["error_file"],
    )
    _instrument_logger(rl)
    mc = MetacriticClient(config, rl)
    redis_client = RedisStreamClient(RedisConfig.from_app_config(config))
    service = ResearcherService(
        config,
        temp_db,
        mc,
        rl,
        external_stubs["pw"],
        external_stubs["llm"],
        external_stubs["ytdlp"],
        redis_client=redis_client,
    )
    service.embedding = external_stubs["embedding"]
    try:
        yield service
    finally:
        rl.close()


@pytest.fixture
def site_researcher(
    new_game_config: dict[str, Any],
    temp_db: Database,
    external_stubs: dict[str, Any],
):
    site = SiteResearcher(new_game_config)
    apply_stubs_to_site(site, external_stubs)
    site.embedding = external_stubs["embedding"]
    _instrument_logger(site.rl)
    try:
        yield site
    finally:
        site.rl.close()
        try:
            site.db.engine.dispose()
        except Exception:
            pass


@pytest.fixture
def db_reader(temp_db: Database) -> DbReader:
    return DbReader(temp_db)


@pytest.fixture
def db_steps(db_reader: DbReader) -> DbSteps:
    return DbSteps(db_reader)


@pytest.fixture
def redis_steps(redis_admin: RedisAdmin) -> RedisSteps:
    return RedisSteps(redis_admin)


@pytest.fixture
def collect_steps() -> CollectSteps:
    return CollectSteps()


@pytest.fixture
def api_steps(api_client: ApiTestClient) -> ApiSteps:
    return ApiSteps(api_client)


@pytest.fixture
def run_registry(new_game_config: dict[str, Any]) -> RunRegistry:
    return RunRegistry(RedisConfig.from_app_config(new_game_config))


@pytest.fixture
def worker_runner(new_game_config: dict[str, Any]) -> WorkerRunner:
    runner = WorkerRunner(new_game_config)
    try:
        yield runner
    finally:
        runner.cleanup()


@pytest.fixture
def worker_steps(worker_runner: WorkerRunner, new_game_config: dict[str, Any]) -> WorkerSteps:
    return WorkerSteps(worker_runner, new_game_config)


@pytest.fixture
def worker_process(worker_steps: WorkerSteps):
    started: list[Any] = []

    def start(**kwargs: Any):
        process = worker_steps.start(**kwargs)
        started.append(process)
        return process

    yield start
    for process in started:
        if process.is_running():
            process.kill()
            process.wait(timeout=2.0)


@pytest.fixture
def api_client(
    monkeypatch: pytest.MonkeyPatch,
    new_game_config: dict[str, Any],
    temp_db: Database,
):
    from web import app as app_module

    save_config(new_game_config)
    monkeypatch.setattr(app_module, "CONFIG_PATH", new_game_config["_config_path"])
    registry = RunRegistry(RedisConfig.from_app_config(new_game_config))
    ctx = app_module.WebContext(new_game_config)
    _instrument_logger(ctx.rl)
    monkeypatch.setattr(app_module, "_run_registry", registry)
    monkeypatch.setattr(app_module, "_web_context", ctx)
    switch = SwitchablePopen()
    monkeypatch.setattr(
        app_module,
        "subprocess",
        SimpleNamespace(Popen=switch.Popen),
    )
    api = ApiTestClient(
        app_module,
        new_game_config,
        registry=registry,
        web_context=ctx,
        popen_switch=switch,
    )
    try:
        yield api
    finally:
        api.close()
        ctx.close()


@pytest.fixture
def ui_browser(
    monkeypatch: pytest.MonkeyPatch,
    new_game_config: dict[str, Any],
    temp_db: Database,
):
    from web import app as app_module

    save_config(new_game_config)
    monkeypatch.setattr(app_module, "CONFIG_PATH", new_game_config["_config_path"])
    registry = RunRegistry(RedisConfig.from_app_config(new_game_config))
    ctx = app_module.WebContext(new_game_config)
    _instrument_logger(ctx.rl)
    monkeypatch.setattr(app_module, "_run_registry", registry)
    monkeypatch.setattr(app_module, "_web_context", ctx)
    server = EphemeralServer(app_module.app)
    server.start()
    browser = UiBrowser(
        server.url,
        http_credentials={
            "username": TEST_AUTH_USERNAME,
            "password": TEST_AUTH_PASSWORD,
        },
    ).start()
    try:
        yield browser
    finally:
        browser.close()
        server.stop()
        ctx.close()


@pytest.fixture
def ui_steps(ui_browser: UiBrowser) -> UiSteps:
    return UiSteps(ui_browser)
