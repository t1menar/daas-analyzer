"""Старт: CONFIG_INVALID без DSN и MIGRATIONS_MISSING без таблицы."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

import pytest

from daas_analyzer.config import load_settings
from daas_analyzer.db.repo import DatabaseUnreachable, ensure_schema_migrations
from daas_analyzer.domain.errors import MigrationsMissing
from daas_analyzer.main import PORT, main, start_init_consumer
from daas_analyzer.mq.consumer import InitConsumer

ROOT = Path(__file__).resolve().parents[1]
_SECRET_KEY = "Bearer sample-key"


def database_url() -> str:
    return os.environ.get(
        "DAAS_TEST_DATABASE_URL",
        "postgresql://daas:change-me@127.0.0.1:5432/daas",
    )


def _psql(sql: str) -> None:
    subprocess.run(
        ["psql", database_url(), "-v", "ON_ERROR_STOP=1", "-c", sql],
        check=True,
        capture_output=True,
        text=True,
    )


def drop_schema_migrations() -> None:
    _psql("DROP TABLE IF EXISTS schema_migrations")


def create_schema_migrations() -> None:
    _psql(
        "CREATE TABLE IF NOT EXISTS schema_migrations ("
        "version bigint PRIMARY KEY, dirty boolean NOT NULL)"
    )


def clear_daas(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in list(os.environ):
        if name.startswith("DAAS_"):
            monkeypatch.delenv(name, raising=False)


def apply_valid_env(monkeypatch: pytest.MonkeyPatch, dsn: str | None = None) -> None:
    clear_daas(monkeypatch)
    monkeypatch.setenv("DAAS_ANALYZER_DATABASE_URL", dsn or database_url())
    monkeypatch.setenv("DAAS_RABBITMQ_URL", "amqp://daas:change-me@127.0.0.1:5672/")
    monkeypatch.setenv("DAAS_LLM_API_KEY", _SECRET_KEY)
    monkeypatch.setenv("DAAS_GIT_DEPLOY_TOKEN", "Bearer deploy-token")


def assert_secret_free(text: str) -> None:
    assert "sample-key" not in text
    assert "deploy-token" not in text
    assert "change-me" not in text
    assert "5672" not in text


def test_ac_043_missing_database_url_exits_and_logs_config_invalid(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    clear_daas(monkeypatch)
    monkeypatch.setenv("DAAS_RABBITMQ_URL", "amqp://daas:change-me@127.0.0.1:5672/")
    monkeypatch.setenv("DAAS_LLM_API_KEY", _SECRET_KEY)
    with pytest.raises(SystemExit) as exc:
        main()
    assert exc.value.code == 1
    lines = [line for line in capsys.readouterr().out.splitlines() if line.strip()]
    assert len(lines) == 1
    data = json.loads(lines[0])
    assert data["code"] == "CONFIG_INVALID"
    assert data["service"] == "daas-analyzer"
    assert data["level"] == "error"
    assert_secret_free(lines[0])


def test_start_init_consumer_spawns_queue_thread(monkeypatch: pytest.MonkeyPatch) -> None:
    spawned: list[str] = []

    class FakeThread:
        def __init__(self, target: object, name: str, daemon: bool) -> None:
            assert target is not None
            assert daemon is True
            spawned.append(name)

        def start(self) -> None:
            spawned.append("started")

    monkeypatch.setattr("daas_analyzer.main.threading.Thread", FakeThread)
    apply_valid_env(monkeypatch)
    consumer = start_init_consumer(load_settings(os.environ))
    assert isinstance(consumer, InitConsumer)
    assert spawned == ["q.init", "started"]


def test_module_entrypoint_exits_1_without_database_url() -> None:
    env = {
        "PATH": os.environ.get("PATH", ""),
        "PYTHONPATH": str(ROOT / "src"),
        "PYTHONUNBUFFERED": "1",
        "PYTHONUTF8": "1",
        "DAAS_LLM_API_KEY": _SECRET_KEY,
    }
    proc = subprocess.run(
        [sys.executable, "-m", "daas_analyzer.main"],
        env=env,
        capture_output=True,
        text=True,
        timeout=5,
        check=False,
    )
    assert proc.returncode == 1
    assert "CONFIG_INVALID" in proc.stdout
    assert_secret_free(proc.stdout)
    assert_secret_free(proc.stderr)


def test_ac_033_missing_schema_migrations(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    drop_schema_migrations()
    apply_valid_env(monkeypatch)
    with pytest.raises(SystemExit) as exc:
        main()
    assert exc.value.code != 0
    lines = [line for line in capsys.readouterr().out.splitlines() if line.strip()]
    assert len(lines) == 1
    data = json.loads(lines[0])
    assert data["code"] == "MIGRATIONS_MISSING"
    assert "schema_migrations" in data["msg"]
    assert_secret_free(lines[0])


def test_schema_migrations_present_then_absent() -> None:
    create_schema_migrations()
    try:
        ensure_schema_migrations(database_url())
        ssl_dsn = database_url()
        if "?" in ssl_dsn:
            ssl_dsn = ssl_dsn.replace("postgresql://", "postgres://", 1)
        else:
            ssl_dsn = database_url().replace("postgresql://", "postgres://", 1) + "?sslmode=disable"
        ensure_schema_migrations(ssl_dsn)
    finally:
        drop_schema_migrations()
    with pytest.raises(MigrationsMissing) as exc:
        ensure_schema_migrations(database_url())
    assert exc.value.code == "MIGRATIONS_MISSING"
    assert "change-me" not in str(exc.value)


def test_unreachable_database_hides_dsn(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    dsn = "postgresql://daas:change-me@127.0.0.1:1/daas"
    with pytest.raises(DatabaseUnreachable) as exc:
        ensure_schema_migrations(dsn)
    assert "change-me" not in str(exc.value)
    assert "127.0.0.1" not in str(exc.value)

    apply_valid_env(monkeypatch, dsn)
    with pytest.raises(SystemExit) as exit_exc:
        main()
    assert exit_exc.value.code == 1
    out = capsys.readouterr().out
    assert "MIGRATIONS_MISSING" not in out
    assert "CONFIG_INVALID" not in out
    assert "Не удалось подключиться к базе" in out
    assert_secret_free(out)


def test_main_serves_after_schema_migrations(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    create_schema_migrations()
    try:
        apply_valid_env(monkeypatch)
        started: list[str] = []
        consumers: list[object] = []

        def fake_serve(host: str = "", port: int = 0, server: object | None = None) -> None:
            started.append(f"{host}:{port}")

        monkeypatch.setattr("daas_analyzer.main.serve", fake_serve)
        monkeypatch.setattr(
            "daas_analyzer.main.start_init_consumer",
            lambda settings: consumers.append(settings),
        )
        main()
        assert started == ["0.0.0.0:8093"]
        assert len(consumers) == 1
        out = capsys.readouterr().out
        assert "MIGRATIONS_MISSING" not in out
        assert_secret_free(out)
    finally:
        drop_schema_migrations()


def _read_health() -> tuple[int, bytes]:
    url = f"http://127.0.0.1:{PORT}/healthz"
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


def test_module_entrypoint_answers_healthz() -> None:
    create_schema_migrations()
    env = {
        "PATH": os.environ.get("PATH", ""),
        "PYTHONPATH": str(ROOT / "src"),
        "PYTHONUNBUFFERED": "1",
        "PYTHONUTF8": "1",
        "DAAS_ANALYZER_DATABASE_URL": database_url(),
        "DAAS_RABBITMQ_URL": "amqp://daas:change-me@127.0.0.1:5672/",
        "DAAS_LLM_API_KEY": _SECRET_KEY,
        "DAAS_GIT_DEPLOY_TOKEN": "Bearer deploy-token",
    }
    proc = subprocess.Popen(
        [sys.executable, "-m", "daas_analyzer.main"],
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    stdout = ""
    stderr = ""
    try:
        status, body = _read_health()
        assert status == 200
        assert body == b"ok"
    finally:
        if proc.poll() is None:
            proc.terminate()
        try:
            stdout, stderr = proc.communicate(timeout=3)
        except subprocess.TimeoutExpired:
            proc.kill()
            stdout, stderr = proc.communicate(timeout=3)
        drop_schema_migrations()
    assert_secret_free(stdout)
    assert_secret_free(stderr)
