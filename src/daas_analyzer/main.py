"""Точка входа: конфиг, schema_migrations и GET /healthz на порту 8093."""

from __future__ import annotations

import os
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from daas_analyzer.config import load_settings
from daas_analyzer.db.repo import DatabaseUnreachable, ensure_schema_migrations
from daas_analyzer.domain.errors import ConfigInvalid, MigrationsMissing
from daas_analyzer.log import configure_logging, get_logger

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
    try:
        settings = load_settings(os.environ)
    except ConfigInvalid as exc:
        configure_logging("error")
        get_logger().error(exc.message, code=exc.code)
        raise SystemExit(1) from None
    configure_logging(settings.log_level)
    log = get_logger()
    try:
        ensure_schema_migrations(settings.database_url)
    except MigrationsMissing as exc:
        log.error(exc.message, code=exc.code)
        raise SystemExit(1) from None
    except DatabaseUnreachable:
        log.error("Не удалось подключиться к базе")
        raise SystemExit(1) from None
    log.info("Процесс запущен")
    serve(HOST, PORT)


if __name__ == "__main__":
    main()
