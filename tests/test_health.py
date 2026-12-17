"""Проверка GET /healthz процесса анализатора."""

from __future__ import annotations

import threading
import time
import urllib.error
import urllib.request

from daas_analyzer.main import HOST, PORT, make_server, serve


def _read(port: int, path: str) -> tuple[int, bytes]:
    url = f"http://127.0.0.1:{port}{path}"
    last_error: Exception | None = None
    for _ in range(50):
        try:
            with urllib.request.urlopen(url, timeout=2) as response:
                return response.status, response.read()
        except urllib.error.HTTPError as exc:
            return exc.code, exc.read()
        except (ConnectionError, urllib.error.URLError) as exc:
            last_error = exc
            time.sleep(0.02)
    raise AssertionError(last_error)


def test_healthz_returns_ok() -> None:
    server = make_server("127.0.0.1", 0)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    port = int(server.server_address[1])
    try:
        status, body = _read(port, "/healthz")
        assert status == 200
        assert body == b"ok"
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=3)


def test_unknown_path_returns_404() -> None:
    server = make_server("127.0.0.1", 0)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    port = int(server.server_address[1])
    try:
        status, _body = _read(port, "/readyz")
        assert status == 404
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=3)


def test_serve_answers_healthz() -> None:
    server = make_server("127.0.0.1", 0)
    thread = threading.Thread(target=lambda: serve(server=server), daemon=True)
    thread.start()
    port = int(server.server_address[1])
    try:
        status, body = _read(port, "/healthz?live=1")
        assert status == 200
        assert body == b"ok"
    finally:
        server.shutdown()
        thread.join(timeout=3)


def test_default_bind_is_port_8093() -> None:
    assert HOST == "0.0.0.0"
    assert PORT == 8093
