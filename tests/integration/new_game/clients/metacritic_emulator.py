from __future__ import annotations

import socket
import threading
import time
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Callable
from urllib.parse import parse_qs, urlsplit


class RequestGate:
    """Управляемая задержка ответа: сообщает о приходе запроса и ждёт release."""

    def __init__(self) -> None:
        self.arrived = threading.Event()
        self.release = threading.Event()
        self.timed_out = False

    def wait(self, timeout: float = 30.0) -> None:
        self.arrived.set()
        if not self.release.wait(timeout):
            self.timed_out = True

    def open(self) -> None:
        self.release.set()


@dataclass
class ResponseSpec:
    status: int = 200
    body: str = ""
    content_type: str = "text/html; charset=utf-8"
    delay: float = 0.0
    drop: bool = False
    gate: RequestGate | None = None
    callback: Callable[[], None] | None = None


class _EmulatorHandler(BaseHTTPRequestHandler):
    server_version = "NewGameEmulator/1.0"

    def log_message(self, format: str, *args) -> None:  # noqa: A002
        return

    def do_GET(self) -> None:  # noqa: N802
        self.server.emulator._handle(self)  # type: ignore[attr-defined]

    def do_HEAD(self) -> None:  # noqa: N802
        self.server.emulator._handle(self, head=True)  # type: ignore[attr-defined]


class MetacriticEmulator:
    """Локальный HTTP-эмулятор Metacritic для детерминированных тестов."""

    def __init__(self, host: str = "127.0.0.1", port: int = 0) -> None:
        self._host = host
        self._port = port
        self._lock = threading.Lock()
        self._routes: dict[str, ResponseSpec] = {}
        self._requests: list[str] = []
        self._condition = threading.Condition(self._lock)
        self._httpd: ThreadingHTTPServer | None = None
        self._thread: threading.Thread | None = None

    @property
    def base_url(self) -> str:
        return f"http://{self._host}:{self._port}"

    @property
    def list_url(self) -> str:
        return f"{self.base_url}/browse/game/all/all/all-time/new/"

    @property
    def requests(self) -> list[str]:
        with self._lock:
            return list(self._requests)

    def start(self) -> None:
        if self._httpd is not None:
            return
        httpd = ThreadingHTTPServer((self._host, self._port), _EmulatorHandler)
        httpd.daemon_threads = True
        httpd.emulator = self  # type: ignore[attr-defined]
        self._httpd = httpd
        self._port = int(httpd.server_address[1])
        thread = threading.Thread(
            target=httpd.serve_forever,
            kwargs={"poll_interval": 0.05},
            daemon=True,
        )
        self._thread = thread
        thread.start()

    def stop(self) -> None:
        httpd = self._httpd
        self._httpd = None
        if httpd is not None:
            httpd.shutdown()
            httpd.server_close()
        thread = self._thread
        self._thread = None
        if thread is not None and thread is not threading.current_thread():
            thread.join(timeout=2)
        with self._lock:
            for spec in self._routes.values():
                if spec.gate is not None:
                    spec.gate.release.set()

    def clear(self) -> None:
        with self._lock:
            for spec in self._routes.values():
                if spec.gate is not None:
                    spec.gate.release.set()
            self._routes.clear()
        self.reset_requests()

    def reset_requests(self) -> None:
        with self._condition:
            self._requests.clear()
            self._condition.notify_all()

    def _route_key(self, raw_path: str) -> tuple[str, str]:
        parts = urlsplit(raw_path)
        path = parts.path
        query = parse_qs(parts.query)
        if path == "/game/":
            return "home", path
        if path.startswith("/browse/game/"):
            page = query.get("page", ["1"])[0]
            return f"listing:{page}", path
        if path.startswith("/game/"):
            bits = [b for b in path.split("/") if b]
            if len(bits) == 2:
                return f"game:{bits[1]}", path
            if len(bits) >= 3:
                return f"reviews:{bits[1]}:{bits[2]}", path
        return f"other:{path}", path

    def set_route(
        self,
        key: str,
        *,
        body: str = "",
        status: int = 200,
        delay: float = 0.0,
        drop: bool = False,
        gate: RequestGate | None = None,
        content_type: str = "text/html; charset=utf-8",
        callback: Callable[[], None] | None = None,
    ) -> None:
        with self._lock:
            old = self._routes.get(key)
            if old is not None and old.gate is not None and old.gate is not gate:
                old.gate.release.set()
            self._routes[key] = ResponseSpec(
                status=status,
                body=body,
                content_type=content_type,
                delay=delay,
                drop=drop,
                gate=gate,
                callback=callback,
            )

    def set_home(
        self,
        body: str,
        *,
        status: int = 200,
        delay: float = 0.0,
        drop: bool = False,
        gate: RequestGate | None = None,
        callback: Callable[[], None] | None = None,
    ) -> None:
        self.set_route(
            "home",
            body=body,
            status=status,
            delay=delay,
            drop=drop,
            gate=gate,
            callback=callback,
        )

    def set_listing(
        self,
        page: int,
        body: str,
        *,
        status: int = 200,
        delay: float = 0.0,
        drop: bool = False,
        gate: RequestGate | None = None,
        callback: Callable[[], None] | None = None,
    ) -> None:
        self.set_route(
            f"listing:{page}",
            body=body,
            status=status,
            delay=delay,
            drop=drop,
            gate=gate,
            callback=callback,
        )

    def set_listing_status(
        self,
        status: int,
        *,
        page: int | None = None,
        body: str = "error",
        delay: float = 0.0,
    ) -> None:
        if page is None:
            for p in range(1, 100):
                self.set_route(f"listing:{p}", body=body, status=status, delay=delay)
        else:
            self.set_route(f"listing:{page}", body=body, status=status, delay=delay)

    def set_game(
        self,
        slug: str,
        body: str,
        *,
        status: int = 200,
        delay: float = 0.0,
        drop: bool = False,
        gate: RequestGate | None = None,
    ) -> None:
        self.set_route(
            f"game:{slug}",
            body=body,
            status=status,
            delay=delay,
            drop=drop,
            gate=gate,
        )

    def set_reviews(
        self,
        slug: str,
        review_type: str,
        body: str,
        *,
        status: int = 200,
        delay: float = 0.0,
    ) -> None:
        self.set_route(
            f"reviews:{slug}:{review_type}-reviews",
            body=body,
            status=status,
            delay=delay,
        )

    def set_default_game_pages(self, slugs: list[str], *, title_prefix: str = "Game") -> None:
        from tests.integration.new_game.data.pages import game_page_html

        for slug in slugs:
            self.set_game(slug, game_page_html(slug, f"{title_prefix} {slug}"))

    def _handle(self, handler: BaseHTTPRequestHandler, head: bool = False) -> None:
        key, path = self._route_key(handler.path)
        with self._condition:
            self._requests.append(handler.path)
            self._condition.notify_all()
            spec = self._routes.get(key)
        if spec is None:
            spec = ResponseSpec(status=404, body="not found")
        if spec.callback is not None:
            try:
                spec.callback()
            except Exception:
                pass
        if spec.gate is not None:
            spec.gate.wait(timeout=max(30.0, spec.delay + 1.0))
        if spec.delay:
            time.sleep(spec.delay)
        if spec.drop:
            try:
                handler.connection.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            try:
                handler.connection.close()
            except OSError:
                pass
            handler.close_connection = True
            return
        data = spec.body.encode("utf-8")
        try:
            handler.send_response(spec.status)
            handler.send_header("Content-Type", spec.content_type)
            handler.send_header("Content-Length", str(len(data)))
            handler.end_headers()
            if not head:
                handler.wfile.write(data)
        except (BrokenPipeError, ConnectionResetError, OSError):
            pass

    def requests_matching(self, substring: str) -> list[str]:
        return [item for item in self.requests if substring in item]

    def count_requests(self, substring: str) -> int:
        return len(self.requests_matching(substring))

    def count_listing_page(self, page: int) -> int:
        if page == 1:
            return len([
                p for p in self.requests
                if p.startswith("/browse/game/") and "page=" not in p
            ])
        return self.count_requests(f"page={page}")

    def wait_for_requests(
        self,
        substring: str,
        *,
        count: int = 1,
        timeout: float = 5.0,
    ) -> bool:
        deadline = time.monotonic() + timeout
        with self._condition:
            while True:
                found = sum(1 for p in self._requests if substring in p)
                if found >= count:
                    return True
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return False
                self._condition.wait(timeout=min(0.05, remaining))
