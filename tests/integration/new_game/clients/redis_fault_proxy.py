from __future__ import annotations

import socket
import threading
import time
from collections import deque
from typing import Any
from urllib.parse import urlsplit


_CRLF = b"\r\n"


def _parse_resp(buffer: bytes) -> tuple[Any, int] | None:
    """Минимальный RESP2-парсер: возвращает (значение, сколько байт занято)."""
    if not buffer:
        return None
    prefix = buffer[:1]
    if prefix in (b"+", b"-", b":", b"#", b",", b"(", b"_"):
        idx = buffer.find(_CRLF, 1)
        if idx < 0:
            return None
        raw = buffer[1:idx]
        if prefix == b":":
            try:
                value: Any = int(raw)
            except ValueError:
                value = raw
        else:
            value = raw.decode("utf-8", errors="replace")
        return value, idx + 2
    if prefix in (b"$", b"="):
        idx = buffer.find(_CRLF, 1)
        if idx < 0:
            return None
        try:
            length = int(buffer[1:idx])
        except ValueError:
            return None
        if length < 0:
            return None, idx + 2
        end = idx + 2 + length
        if len(buffer) < end + 2:
            return None
        raw = buffer[idx + 2:end]
        return raw.decode("utf-8", errors="replace"), end + 2
    if prefix in (b"*", b"~", b">", b"%"):
        idx = buffer.find(_CRLF, 1)
        if idx < 0:
            return None
        try:
            count = int(buffer[1:idx])
        except ValueError:
            return None
        pos = idx + 2
        if count < 0:
            return None, pos
        item_count = count * 2 if prefix == b"%" else count
        items: list[Any] = []
        for _ in range(item_count):
            parsed = _parse_resp(buffer[pos:])
            if parsed is None:
                return None
            item, consumed = parsed
            items.append(item)
            pos += consumed
        return items, pos
    # fallback inline command/response
    idx = buffer.find(_CRLF)
    if idx < 0:
        return None
    return buffer[:idx].decode("utf-8", errors="replace"), idx + 2


def _read_resp(sock: socket.socket, buffer: bytearray) -> tuple[Any, bytes] | None:
    while True:
        parsed = _parse_resp(bytes(buffer))
        if parsed is not None:
            value, consumed = parsed
            raw = bytes(buffer[:consumed])
            del buffer[:consumed]
            return value, raw
        try:
            chunk = sock.recv(65536)
        except OSError:
            return None
        if not chunk:
            return None
        buffer.extend(chunk)


class _FaultController:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._condition = threading.Condition(self._lock)
        self.offline = False
        self._xadd_decisions: deque[str] = deque()
        self._default_xadd = "ok"
        self._offline_after_xadd_success: int | None = None
        self.xadd_attempts = 0
        self.xadd_connections_dropped = 0
        self.xadd_applied = 0
        self.commands_seen = 0

    def reset(self) -> None:
        with self._condition:
            self.offline = False
            self._xadd_decisions.clear()
            self._default_xadd = "ok"
            self._offline_after_xadd_success = None
            self.xadd_attempts = 0
            self.xadd_connections_dropped = 0
            self.xadd_applied = 0
            self.commands_seen = 0
            self._condition.notify_all()

    def set_offline(self, offline: bool = True) -> None:
        with self._condition:
            self.offline = offline
            self._condition.notify_all()

    def fail_next_xadd(self, decisions: list[str]) -> None:
        with self._condition:
            self._xadd_decisions.extend(decisions)

    def fail_all_xadd(self) -> None:
        with self._condition:
            self._default_xadd = "fail_before"

    def allow_xadd(self) -> None:
        with self._condition:
            self._default_xadd = "ok"

    def offline_after_xadd_success(self, count: int) -> None:
        with self._condition:
            self._offline_after_xadd_success = count

    def allow_connection(self) -> bool:
        with self._lock:
            return not self.offline

    def before_command(self, name: str) -> str:
        upper = name.upper()
        with self._condition:
            self.commands_seen += 1
            if upper == "XADD":
                self.xadd_attempts += 1
                self._condition.notify_all()
                if self.offline:
                    self.xadd_connections_dropped += 1
                    return "drop_before"
                decision = (
                    self._xadd_decisions.popleft()
                    if self._xadd_decisions
                    else self._default_xadd
                )
                if decision != "ok":
                    self.xadd_connections_dropped += 1
                return decision
            if self.offline:
                return "drop_before"
            return "ok"

    def after_xadd_reply(self, reply: Any) -> None:
        with self._condition:
            is_error = isinstance(reply, str) and reply.startswith("ERR")
            # RESP error parse returns message without '-' prefix; detect via negative reply raw
            if isinstance(reply, str) and reply.startswith("ERR"):
                return
            self.xadd_applied += 1
            if (
                self._offline_after_xadd_success is not None
                and self.xadd_applied >= self._offline_after_xadd_success
            ):
                self.offline = True
            self._condition.notify_all()

    def note_after_write_drop(self) -> None:
        with self._condition:
            self.xadd_applied += 1
            if (
                self._offline_after_xadd_success is not None
                and self.xadd_applied >= self._offline_after_xadd_success
            ):
                self.offline = True
            self._condition.notify_all()

    def wait_for_xadd_attempts(self, count: int = 1, timeout: float = 5.0) -> bool:
        deadline = time.monotonic() + timeout
        with self._condition:
            while self.xadd_attempts < count:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return False
                self._condition.wait(timeout=min(0.05, remaining))
            return True


class RedisFaultProxy:
    """TCP/RESP-прокси перед реальным Redis с управляемыми сбоями XADD/команд."""

    def __init__(self, redis_url: str, host: str = "127.0.0.1") -> None:
        parsed = urlsplit(redis_url)
        self._upstream_host = parsed.hostname or "127.0.0.1"
        self._upstream_port = int(parsed.port or 6379)
        self._db = (parsed.path or "/0").lstrip("/") or "0"
        self._host = host
        self._port = 0
        self.controller = _FaultController()
        self._listener: socket.socket | None = None
        self._stop_event = threading.Event()
        self._accept_thread: threading.Thread | None = None
        self._lock = threading.Lock()
        self._active_sockets: set[socket.socket] = set()
        self._active_threads: set[threading.Thread] = set()

    @property
    def url(self) -> str:
        return f"redis://{self._host}:{self._port}/{self._db}"

    @property
    def host(self) -> str:
        return self._host

    @property
    def port(self) -> int:
        return self._port

    @property
    def is_running(self) -> bool:
        with self._lock:
            return self._listener is not None

    def start(self) -> None:
        with self._lock:
            if self._listener is not None:
                return
            listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            listener.bind((self._host, 0))
            self._port = int(listener.getsockname()[1])
            listener.listen(100)
            listener.settimeout(0.1)
            self._listener = listener
            self._stop_event = threading.Event()
            thread = threading.Thread(
                target=self._accept_loop,
                args=(listener, self._stop_event),
                daemon=True,
            )
            self._accept_thread = thread
            thread.start()

    def stop(self) -> None:
        with self._lock:
            listener = self._listener
            self._listener = None
            accept_thread = self._accept_thread
            self._accept_thread = None
            sockets = list(self._active_sockets)
            self._active_sockets.clear()
            threads = list(self._active_threads)
            self._active_threads.clear()
        self._stop_event.set()
        if listener is not None:
            try:
                listener.close()
            except OSError:
                pass
        for sock in sockets:
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            try:
                sock.close()
            except OSError:
                pass
        if accept_thread is not None and accept_thread is not threading.current_thread():
            accept_thread.join(timeout=1.0)
        for thread in threads:
            if thread is not threading.current_thread():
                thread.join(timeout=1.0)

    def _accept_loop(self, listener: socket.socket, stop_event: threading.Event) -> None:
        while not stop_event.is_set():
            try:
                client, _ = listener.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            if not self.controller.allow_connection():
                try:
                    client.close()
                except OSError:
                    pass
                continue
            thread = threading.Thread(
                target=self._serve_connection,
                args=(client, stop_event),
                daemon=True,
            )
            with self._lock:
                self._active_threads.add(thread)
            thread.start()

    def _register(self, sock: socket.socket) -> None:
        with self._lock:
            self._active_sockets.add(sock)

    def _unregister(self, sock: socket.socket) -> None:
        with self._lock:
            self._active_sockets.discard(sock)

    @staticmethod
    def _close(sock: socket.socket | None) -> None:
        if sock is None:
            return
        try:
            sock.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        try:
            sock.close()
        except OSError:
            pass

    def _serve_connection(self, client: socket.socket, stop_event: threading.Event) -> None:
        upstream: socket.socket | None = None
        try:
            client.settimeout(0.5)
            if not self.controller.allow_connection():
                return
            try:
                upstream = socket.create_connection(
                    (self._upstream_host, self._upstream_port),
                    timeout=1.0,
                )
            except OSError:
                return
            client.settimeout(None)
            upstream.settimeout(None)
            self._register(client)
            self._register(upstream)
            client_buf = bytearray()
            upstream_buf = bytearray()
            while not stop_event.is_set():
                item = _read_resp(client, client_buf)
                if item is None:
                    break
                command, raw_command = item
                if not isinstance(command, list) or not command:
                    break
                name = str(command[0] or "")
                decision = self.controller.before_command(name)
                if decision in ("drop_before", "fail_before"):
                    break
                if decision == "fail_after_write":
                    try:
                        upstream.sendall(raw_command)
                        reply_item = _read_resp(upstream, upstream_buf)
                    except OSError:
                        reply_item = None
                    if reply_item is not None:
                        self.controller.note_after_write_drop()
                    break
                try:
                    upstream.sendall(raw_command)
                    reply_item = _read_resp(upstream, upstream_buf)
                except OSError:
                    break
                if reply_item is None:
                    break
                reply, raw_reply = reply_item
                if name.upper() == "XADD":
                    self.controller.after_xadd_reply(reply)
                try:
                    client.sendall(raw_reply)
                except OSError:
                    break
                if not self.controller.allow_connection():
                    break
        except OSError:
            pass
        finally:
            self._unregister(client)
            if upstream is not None:
                self._unregister(upstream)
            self._close(client)
            self._close(upstream)
