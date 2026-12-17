"""Точка входа: GET /healthz на порту 8093."""

from __future__ import annotations

from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

HOST = "0.0.0.0"
PORT = 8093


class HealthHandler(BaseHTTPRequestHandler):
    """Живость процесса. Зависимости не проверяет."""

    def do_GET(self) -> None:
        path = self.path.split("?", 1)[0]
        if path != "/healthz":
            self.send_error(404)
            return
        body = b"ok"
        self.send_response(200)
        self.send_header("Content-Type", "text/plain; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, format: str, *args: object) -> None:
        return


class HealthServer(ThreadingHTTPServer):
    allow_reuse_address = True
    daemon_threads = True


def make_server(host: str = HOST, port: int = PORT) -> HealthServer:
    return HealthServer((host, port), HealthHandler)


def serve(
    host: str = HOST,
    port: int = PORT,
    server: ThreadingHTTPServer | None = None,
) -> None:
    httpd = server if server is not None else make_server(host, port)
    try:
        httpd.serve_forever()
    finally:
        httpd.server_close()


def main() -> None:
    serve(HOST, PORT)


if __name__ == "__main__":
    main()
