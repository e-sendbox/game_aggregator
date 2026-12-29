from __future__ import annotations

from src.db import Database
from web.context import WebContext


def test_web_context_creates_only_web_dependencies(config, tmp_path):
    """Проверяет: WebContext содержит только веб-зависимости, без клиентов ресерча."""
    cfg = dict(config)
    cfg["logging"] = {
        "dir": str(tmp_path),
        "access_file": "access.log",
        "error_file": "error.log",
    }

    ctx = WebContext(cfg)
    try:
        assert isinstance(ctx.db, Database)
        for attr in ("rl", "mc", "llm", "embedding", "publisher", "kafka_config", "events"):
            assert hasattr(ctx, attr)
        for attr in (
            "pw",
            "ytdlp",
            "redis",
            "collect_registration",
            "collect_worker",
            "service",
        ):
            assert not hasattr(ctx, attr)
    finally:
        ctx.close()

    assert ctx.rl.access_fh.closed
    assert ctx.rl.error_fh.closed
