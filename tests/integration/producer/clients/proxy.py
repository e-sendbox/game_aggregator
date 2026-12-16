from __future__ import annotations

import socket
import threading


class FaultProxy:
    def __init__(self, upstream: str, host: str = "127.0.0.1") -> None:
        upstream_host, upstream_port = upstream.rsplit(":", 1)
        self._upstream_host = upstream_host
        self._upstream_port = int(upstream_port)
        self._host = host
        self._port = 0
        self._listener: socket.socket | None = None
        self._stop_event: threading.Event | None = None
        self._accept_thread: threading.Thread | None = None
        self._active_sockets: set[socket.socket] = set()
        self._active_threads: set[threading.Thread] = set()
        self._lock = threading.Lock()

    @property
    def bootstrap_servers(self) -> str:
        return f"{self._host}:{self._port}"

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
            if self._port == 0:
                listener.bind((self._host, 0))
                self._port = listener.getsockname()[1]
            else:
                listener.bind((self._host, self._port))
            listener.listen(50)
            listener.settimeout(0.1)
            stop_event = threading.Event()
            self._listener = listener
            self._stop_event = stop_event
            accept_thread = threading.Thread(
                target=self._accept_loop,
                args=(listener, stop_event),
                daemon=True,
            )
            self._accept_thread = accept_thread
            accept_thread.start()

    def stop(self) -> None:
        with self._lock:
            listener = self._listener
            self._listener = None
            stop_event = self._stop_event
            self._stop_event = None
            sockets = list(self._active_sockets)
            self._active_sockets.clear()
            threads = list(self._active_threads)
            self._active_threads.clear()
            accept_thread = self._accept_thread
            self._accept_thread = None
        if stop_event is not None:
            stop_event.set()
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
        joinable = [accept_thread, *threads]
        for thread in joinable:
            if thread is not None and thread is not threading.current_thread():
                thread.join(timeout=0.5)

    def _accept_loop(
        self,
        listener: socket.socket,
        stop_event: threading.Event,
    ) -> None:
        while not stop_event.is_set():
            try:
                client, _ = listener.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            try:
                upstream = socket.create_connection(
                    (self._upstream_host, self._upstream_port),
                    timeout=2.0,
                )
                upstream.settimeout(None)
                client.settimeout(None)
            except OSError:
                try:
                    client.close()
                except OSError:
                    pass
                continue
            with self._lock:
                if stop_event.is_set():
                    client.close()
                    upstream.close()
                    break
                self._active_sockets.update((client, upstream))
            pair = (client, upstream)
            for source, target in ((client, upstream), (upstream, client)):
                relay = threading.Thread(
                    target=self._relay,
                    args=(source, target, stop_event, pair),
                    daemon=True,
                )
                with self._lock:
                    self._active_threads.add(relay)
                relay.start()

    @staticmethod
    def _relay(
        source: socket.socket,
        target: socket.socket,
        stop_event: threading.Event,
        pair: tuple[socket.socket, socket.socket],
    ) -> None:
        try:
            while not stop_event.is_set():
                data = source.recv(65536)
                if not data:
                    break
                target.sendall(data)
        except OSError:
            pass
        finally:
            for sock in pair:
                try:
                    sock.close()
                except OSError:
                    pass
