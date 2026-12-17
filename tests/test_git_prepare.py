"""T-AN-004: ветка, archived, daas-meta.json и git-учётные данные."""

from __future__ import annotations

import json
import os
import pwd
import shutil
import socket
import subprocess
import threading
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import cast

import pytest

from daas_analyzer.domain.errors import AnalyzerError
from daas_analyzer.domain.models import JobCheckpoint, ServiceGitState
from daas_analyzer.git.clone import prepare_git
from daas_analyzer.log import configure_logging
from daas_analyzer.pipelines.init import prepare_git_for_init

ROOT = Path(__file__).resolve().parents[1]
TENANT = "00000000-0000-4000-8000-000000000010"
TOKEN = "sample-token"
DEPLOY = "deploy-secret-value"
Respond = Callable[[str, dict[str, str]], tuple[int, bytes, float]]


class FixtureServer(ThreadingHTTPServer):
    """Локальный HTTP. В журнал процесса токен не пишет."""

    allow_reuse_address = True
    daemon_threads = True

    def __init__(self, respond: Respond) -> None:
        super().__init__(("127.0.0.1", 0), _Handler)
        self.respond = respond
        self.hits: list[tuple[str, dict[str, str]]] = []


class _Handler(BaseHTTPRequestHandler):
    def do_GET(self) -> None:
        server = cast(FixtureServer, self.server)
        headers = {key.lower(): value for key, value in self.headers.items()}
        path = self.path.split("?", 1)[0]
        server.hits.append((path, headers))
        status, body, delay = server.respond(path, headers)
        if delay > 0:
            time.sleep(delay)
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, template: str, *args: object) -> None:
        return


@contextmanager
def fixture_server(respond: Respond) -> Iterator[FixtureServer]:
    server = FixtureServer(respond)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield server
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=2)


def base_url(server: FixtureServer) -> str:
    raw_host, raw_port = server.server_address[:2]
    host = raw_host.decode() if isinstance(raw_host, bytes) else raw_host
    return f"http://{host}:{int(raw_port)}"


def json_body(payload: object) -> bytes:
    return json.dumps(payload).encode()


def core_token(token: str | None, status: int = 200, delay: float = 0.0) -> Respond:
    def respond(path: str, headers: dict[str, str]) -> tuple[int, bytes, float]:
        del path, headers
        if status != 200:
            body = json_body(
                {
                    "error": {
                        "code": "TOKEN_DECRYPT_FAILED",
                        "message": "Токен не расшифрован",
                        "details": {},
                    }
                }
            )
            return status, body, delay
        return status, json_body({"token": token}), delay

    return respond


def constant(status: int, payload: object, delay: float = 0.0) -> Respond:
    def respond(path: str, headers: dict[str, str]) -> tuple[int, bytes, float]:
        del path, headers
        return status, json_body(payload), delay

    return respond


def closed_port() -> int:
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    port = int(sock.getsockname()[1])
    sock.close()
    return port


def git_env(when: str) -> dict[str, str]:
    env = os.environ.copy()
    env.update(
        {
            "GIT_AUTHOR_NAME": "Daas",
            "GIT_AUTHOR_EMAIL": "daas@example.com",
            "GIT_COMMITTER_NAME": "Daas",
            "GIT_COMMITTER_EMAIL": "daas@example.com",
            "GIT_AUTHOR_DATE": when,
            "GIT_COMMITTER_DATE": when,
        }
    )
    return env


def run_git(args: list[str], env: dict[str, str]) -> str:
    completed = subprocess.run(args, check=True, capture_output=True, text=True, env=env)
    return completed.stdout.strip()


def init_repo(
    path: Path,
    *,
    branch: str = "main",
    files: dict[str, str] | None = None,
    when: str = "2020-01-01T00:00:00Z",
) -> str:
    path.mkdir(parents=True)
    env = git_env(when)
    run_git(["git", "init", "-b", branch, str(path)], env)
    payload = files or {"README.md": "demo\n"}
    for name, content in payload.items():
        target = path / name
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(content, encoding="utf-8")
        run_git(["git", "-C", str(path), "add", name], env)
    run_git(["git", "-C", str(path), "commit", "-m", "init"], env)
    return run_git(["git", "-C", str(path), "rev-parse", "HEAD"], env)


def write_recording_git(directory: Path) -> Path:
    directory.mkdir()
    path = directory / "git"
    path.write_text(
        """#!/usr/bin/env python3
import json
import os
import sys
from pathlib import Path

record_path = Path(os.environ["GIT_RECORD"])
argv = sys.argv[1:]
askpass = os.environ.get("GIT_ASKPASS", "")
printed = ""
if askpass:
    import subprocess

    printed = subprocess.check_output(
        [askpass, "Password for 'https://github.com':"],
        text=True,
    )
entry = {
    "argv": argv,
    "askpass": askpass,
    "askpass_out": printed,
    "has_encryption_key": "DAAS_TOKEN_ENCRYPTION_KEY" in os.environ,
    "has_deploy_token": "DAAS_GIT_DEPLOY_TOKEN" in os.environ,
}
previous = []
if record_path.exists():
    previous = json.loads(record_path.read_text())
previous.append(entry)
record_path.write_text(json.dumps(previous))
if os.environ.get("GIT_SLEEP") == "1":
    import time

    time.sleep(30)
if os.environ.get("GIT_AUTH_FAIL") == "1":
    secret = printed.strip()
    sys.stderr.write(
        "Authentication failed for https://user:" + secret + "@github.com/example/repo\\n"
    )
    raise SystemExit(128)
if argv and argv[0] == "ls-remote":
    body = os.environ.get("GIT_LS_BODY")
    if body is None:
        sha = "a" * 40
        body = (
            "ref: refs/heads/main\\tHEAD\\n"
            + sha
            + "\\tHEAD\\n"
            + sha
            + "\\trefs/heads/main\\n"
        )
    sys.stdout.write(body)
    raise SystemExit(0)
if "clone" in argv:
    dest = Path(argv[-1])
    if os.environ.get("GIT_FAIL_ON") == "clone":
        dest.mkdir(parents=True, exist_ok=True)
        raise SystemExit(9)
    dest.mkdir(parents=True, exist_ok=True)
    meta = os.environ.get("GIT_WRITE_META")
    if meta:
        (dest / "daas-meta.json").write_text(meta)
    raise SystemExit(0)
if "log" in argv:
    sys.stdout.write("2024-01-15T00:00:00+00:00\\n")
    raise SystemExit(0)
raise SystemExit(0)
""",
        encoding="utf-8",
    )
    path.chmod(0o755)
    return path


def recorded(path: Path) -> list[dict[str, object]]:
    if not path.exists():
        return []
    loaded = json.loads(path.read_text(encoding="utf-8"))
    assert isinstance(loaded, list)
    return loaded


def assert_clean(text: str, *secrets: str) -> None:
    for secret in secrets:
        assert secret not in text


def record_without_askpass(rows: list[dict[str, object]]) -> str:
    hidden: list[dict[str, object]] = []
    for row in rows:
        copy = dict(row)
        copy["askpass_out"] = ""
        hidden.append(copy)
    return json.dumps(hidden)


def prepare(
    tmp_path: Path,
    *,
    job: JobCheckpoint | None = None,
    repo_url: str,
    core_url: str,
    github_api_url: str,
    target_branch: str = "",
    target_branch_source: str = "default",
    timeout_sec: int = 10,
    deploy_token: str = "",
    gitlab_api_url: str = "https://gitlab.com/api/v4",
    stale_after_days: int = 90,
    clock: datetime | None = None,
    git_bin: str = "git",
    dest: Path | None = None,
) -> tuple[JobCheckpoint, ServiceGitState | None]:
    return prepare_git_for_init(
        job or JobCheckpoint(attempt=1, status="running"),
        tenant_id=TENANT,
        repo_url=repo_url,
        dest=dest or (tmp_path / "clone"),
        target_branch=target_branch,
        target_branch_source=target_branch_source,
        timeout_sec=timeout_sec,
        github_api_url=github_api_url,
        core_url=core_url,
        deploy_token=deploy_token,
        gitlab_api_url=gitlab_api_url,
        stale_after_days=stale_after_days,
        clock=clock,
        git_bin=git_bin,
    )


def test_ac_analyzer_020_archived_true_uses_only_fixture_url(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    record = tmp_path / "record.json"
    write_recording_git(tmp_path / "bin")
    monkeypatch.setenv("GIT_RECORD", str(record))
    with (
        fixture_server(core_token(None)) as core,
        fixture_server(constant(200, {"archived": True, "id": 1})) as provider,
    ):
        job, state = prepare(
            tmp_path,
            repo_url="https://github.com/example/archived-demo.git",
            core_url=base_url(core),
            github_api_url=base_url(provider),
            gitlab_api_url=base_url(provider),
            git_bin=str(tmp_path / "bin" / "git"),
        )
    assert job.status == "running"
    assert job.error_code is None
    assert job.attempt == 1
    assert state is not None
    assert state.archived is True
    assert state.archived_known is True
    assert [hit[0] for hit in provider.hits] == ["/repos/example/archived-demo"]
    assert all("api.github.com" not in hit[0] for hit in provider.hits)


def test_ac_analyzer_020_github_403_does_not_fail_init(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    record = tmp_path / "record.json"
    write_recording_git(tmp_path / "bin")
    monkeypatch.setenv("GIT_RECORD", str(record))
    with (
        fixture_server(core_token(None)) as core,
        fixture_server(constant(403, {"message": "forbidden"})) as provider,
    ):
        job, state = prepare(
            tmp_path,
            repo_url="https://github.com/example/archived-demo",
            core_url=base_url(core),
            github_api_url=base_url(provider),
            gitlab_api_url=base_url(provider),
            git_bin=str(tmp_path / "bin" / "git"),
        )
    assert job.status == "running"
    assert job.error_code is None
    assert state is not None
    assert state.archived is False
    assert state.archived_known is False
    assert state.last_commit_at == datetime(2024, 1, 15, tzinfo=UTC)
    assert [hit[0] for hit in provider.hits] == ["/repos/example/archived-demo"]


def test_ac_analyzer_020_file_meta_skips_provider_api(tmp_path: Path) -> None:
    source = tmp_path / "demo"
    when_commit = "2020-01-01T00:00:00Z"
    init_repo(
        source,
        when=when_commit,
        files={
            "daas-meta.json": '{"archived": true, "last_commit_at": "2026-12-01T00:00:00Z"}\n',
            "README.md": "demo\n",
        },
    )
    with (
        fixture_server(core_token(None)) as core,
        fixture_server(constant(500, {"archived": True})) as provider,
    ):
        job, state = prepare(
            tmp_path,
            repo_url=source.as_uri(),
            core_url=base_url(core),
            github_api_url=base_url(provider),
            gitlab_api_url=base_url(provider),
            clock=datetime(2026, 12, 2, tzinfo=UTC),
        )
    assert job.status == "running"
    assert state is not None
    assert state.archived is True
    assert state.archived_known is True
    assert state.last_commit_at == datetime(2026, 12, 1, tzinfo=UTC)
    assert state.staleness == "stale"
    assert state.staleness_reason == "archived"
    assert provider.hits == []
    assert (tmp_path / "clone" / "daas-meta.json").is_file()


def test_ac_analyzer_020_meta_without_archived_is_unknown(tmp_path: Path) -> None:
    source = tmp_path / "demo"
    init_repo(
        source,
        when="2020-01-01T00:00:00Z",
        files={"daas-meta.json": '{"last_commit_at": "2026-12-01T00:00:00Z"}\n'},
    )
    with (
        fixture_server(core_token(None)) as core,
        fixture_server(constant(200, {"archived": True})) as provider,
    ):
        _job, state = prepare(
            tmp_path,
            repo_url=source.as_uri(),
            core_url=base_url(core),
            github_api_url=base_url(provider),
            gitlab_api_url=base_url(provider),
            clock=datetime(2026, 12, 2, tzinfo=UTC),
        )
    assert state is not None
    assert state.archived is False
    assert state.archived_known is False
    assert state.last_commit_at == datetime(2026, 12, 1, tzinfo=UTC)
    assert state.staleness == "fresh"
    assert state.staleness_reason is None
    assert provider.hits == []


def test_ac_analyzer_024_missing_branch_does_not_write_last_commit(tmp_path: Path) -> None:
    source = tmp_path / "repo"
    init_repo(source, branch="main")
    with (
        fixture_server(core_token(None)) as core,
        fixture_server(constant(200, {"archived": True})) as provider,
    ):
        job, state = prepare(
            tmp_path,
            repo_url=source.as_uri(),
            core_url=base_url(core),
            github_api_url=base_url(provider),
            target_branch="absent",
            target_branch_source="explicit",
        )
    assert state is None
    assert job.status == "failed"
    assert job.error_code == "GIT_BRANCH_NOT_FOUND"
    assert job.attempt == 1
    assert job.exchange == "daas.dlx"
    assert job.routing_key == "dlq.job"
    assert job.sse_event == "job.failed"
    assert not (tmp_path / "clone").exists()
    assert provider.hits == []


def test_ac_analyzer_025_auth_script_does_not_grow_attempt(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    bindir = tmp_path / "bin"
    bindir.mkdir()
    git_path = bindir / "git"
    shutil.copyfile(ROOT / "testdata" / "git-reject-auth", git_path)
    git_path.chmod(0o755)
    monkeypatch.setenv("PATH", f"{bindir}{os.pathsep}{os.environ.get('PATH', '')}")
    with (
        fixture_server(core_token(None)) as core,
        fixture_server(constant(200, {"archived": True})) as provider,
    ):
        job, state = prepare(
            tmp_path,
            repo_url="https://github.com/example/archived-demo",
            core_url=base_url(core),
            github_api_url=base_url(provider),
        )
    assert state is None
    assert job.status == "failed"
    assert job.error_code == "GIT_AUTH"
    assert job.attempt == 1
    assert job.exchange == "daas.dlx"
    assert job.routing_key == "dlq.job"
    assert job.sse_event == "job.failed"
    assert provider.hits == []


def test_ac_analyzer_026_empty_branch_keeps_default_source(tmp_path: Path) -> None:
    source = tmp_path / "repo"
    sha = init_repo(source, branch="main", when="2026-12-01T00:00:00Z")
    with (
        fixture_server(core_token(None)) as core,
        fixture_server(constant(200, {"archived": True})) as provider,
    ):
        job, state = prepare(
            tmp_path,
            repo_url=source.as_uri(),
            core_url=base_url(core),
            github_api_url=base_url(provider),
            gitlab_api_url=base_url(provider),
            target_branch="",
            target_branch_source="default",
            clock=datetime(2026, 12, 2, tzinfo=UTC),
        )
    assert job.status == "running"
    assert job.attempt == 1
    assert state is not None
    assert state.target_branch == "main"
    assert state.target_branch_source == "default"
    assert state.commit_sha == sha
    assert state.archived is False
    assert state.archived_known is False
    assert state.last_commit_at == datetime(2026, 12, 1, tzinfo=UTC)
    assert state.staleness == "fresh"
    assert state.staleness_reason is None
    assert provider.hits == []


def test_ac_analyzer_047_askpass_prints_core_token(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    record = tmp_path / "record.json"
    git_bin = write_recording_git(tmp_path / "bin")
    monkeypatch.setenv("GIT_RECORD", str(record))
    monkeypatch.setenv("DAAS_TOKEN_ENCRYPTION_KEY", "encryption-key-value")
    monkeypatch.setenv("DAAS_GIT_DEPLOY_TOKEN", DEPLOY)
    configure_logging("debug")
    with (
        fixture_server(core_token(TOKEN)) as core,
        fixture_server(constant(200, {"archived": False})) as provider,
    ):
        job, state = prepare(
            tmp_path,
            repo_url="https://user:sample-token@github.com/example/archived-demo",
            core_url=base_url(core),
            github_api_url=base_url(provider),
            gitlab_api_url=base_url(provider),
            deploy_token=DEPLOY,
            git_bin=str(git_bin),
        )
    captured = capsys.readouterr()
    assert job.status == "running"
    assert state is not None
    rows = recorded(record)
    assert rows
    assert all(row["askpass_out"] == f"{TOKEN}\n" for row in rows)
    assert all(row["has_encryption_key"] is False for row in rows)
    assert all(row["has_deploy_token"] is False for row in rows)
    assert_clean(record_without_askpass(rows), TOKEN, DEPLOY, "encryption-key-value")
    assert_clean(captured.out + captured.err, TOKEN, DEPLOY, "encryption-key-value")
    assert [hit[0] for hit in core.hits] == [f"/internal/tenants/{TENANT}/git-credential"]
    assert provider.hits
    assert all("authorization" not in hit[1] for hit in provider.hits)
    assert all("private-token" not in hit[1] for hit in provider.hits)


def test_ac_analyzer_047_null_token_clones_without_credentials(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    record = tmp_path / "record.json"
    git_bin = write_recording_git(tmp_path / "bin")
    monkeypatch.setenv("GIT_RECORD", str(record))
    monkeypatch.setenv("GIT_ASKPASS", "/tmp/should-not-run")
    with (
        fixture_server(core_token(None)) as core,
        fixture_server(constant(200, {"archived": False})) as provider,
    ):
        job, state = prepare(
            tmp_path,
            repo_url="https://github.com/example/archived-demo",
            core_url=base_url(core),
            github_api_url=base_url(provider),
            gitlab_api_url=base_url(provider),
            deploy_token="",
            git_bin=str(git_bin),
        )
    assert job.status == "running"
    assert state is not None
    rows = recorded(record)
    assert rows
    assert all(row["askpass"] == "" for row in rows)
    assert any(row["argv"][0] == "clone" for row in rows if isinstance(row["argv"], list))


def _clean_git_env(tmp_path: Path, system: Path | None) -> dict[str, str]:
    """Окружение без safe.directory из образа раннера и домашнего gitconfig."""

    home = tmp_path / "empty-home"
    xdg = tmp_path / "empty-xdg"
    home.mkdir(exist_ok=True)
    xdg.mkdir(exist_ok=True)
    global_config = tmp_path / "global.gitconfig"
    global_config.write_text("", encoding="utf-8")
    env = {
        "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
        "HOME": str(home),
        "XDG_CONFIG_HOME": str(xdg),
        "GIT_CONFIG_GLOBAL": str(global_config),
        "GIT_TERMINAL_PROMPT": "0",
        "LC_ALL": "C",
        "LANG": "C",
    }
    if system is None:
        env["GIT_CONFIG_NOSYSTEM"] = "1"
    else:
        env["GIT_CONFIG_SYSTEM"] = str(system)
    return env


def test_ac_infra_022_safe_directory_clones_foreign_checkout(tmp_path: Path) -> None:
    dockerfile = (ROOT / "Dockerfile").read_text(encoding="utf-8")
    command = "git config --system --add safe.directory '*'"
    assert command in dockerfile
    assert dockerfile.index(command) < dockerfile.index("USER daas")
    source = tmp_path / "demo" / "a-checkout"
    init_repo(source)
    subprocess.run(
        ["sudo", "-n", "chown", "-R", "nobody:nogroup", str(source)],
        check=True,
    )
    try:
        assert source.stat().st_uid == pwd.getpwnam("nobody").pw_uid
        blocked = subprocess.run(
            ["git", "clone", "--depth", "1", source.as_uri(), str(tmp_path / "blocked")],
            capture_output=True,
            text=True,
            env=_clean_git_env(tmp_path, None),
            check=False,
        )
        if blocked.returncode != 0:
            assert "dubious ownership" in blocked.stderr
        system = tmp_path / "system.gitconfig"
        subprocess.run(
            ["git", "config", "--file", str(system), "--add", "safe.directory", "*"],
            check=True,
        )
        allowed = subprocess.run(
            ["git", "clone", "--depth", "1", source.as_uri(), str(tmp_path / "ok")],
            capture_output=True,
            text=True,
            env=_clean_git_env(tmp_path, system),
            check=False,
        )
        assert allowed.returncode == 0
        assert "dubious ownership" not in allowed.stderr
        assert (tmp_path / "ok").is_dir()
    finally:
        subprocess.run(
            ["sudo", "-n", "chown", "-R", f"{os.getuid()}:{os.getgid()}", str(source)],
            check=False,
        )


def test_credential_timeout_does_not_start_clone(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    record = tmp_path / "record.json"
    git_bin = write_recording_git(tmp_path / "bin")
    monkeypatch.setenv("GIT_RECORD", str(record))
    with fixture_server(core_token(TOKEN, delay=3)) as core:
        job, state = prepare(
            tmp_path,
            repo_url="file:///demo/a-checkout",
            core_url=base_url(core),
            github_api_url="http://127.0.0.1:9",
            timeout_sec=1,
            git_bin=str(git_bin),
        )
    assert state is None
    assert job.status == "queued"
    assert job.error_code == "GIT_CREDENTIAL"
    assert job.attempt == 2
    assert job.exchange == "daas.retry"
    assert job.routing_key == "job.init"
    assert job.sse_event == "job.queued"
    assert not record.exists()


def test_credential_404_is_permanent_and_ignores_deploy_token(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    record = tmp_path / "record.json"
    git_bin = write_recording_git(tmp_path / "bin")
    monkeypatch.setenv("GIT_RECORD", str(record))
    configure_logging("debug")
    with fixture_server(core_token(None, status=404)) as core:
        job, state = prepare(
            tmp_path,
            repo_url="https://github.com/example/archived-demo",
            core_url=base_url(core),
            github_api_url="http://127.0.0.1:9",
            deploy_token=DEPLOY,
            git_bin=str(git_bin),
        )
    captured = capsys.readouterr()
    assert state is None
    assert job.status == "failed"
    assert job.error_code == "GIT_CREDENTIAL"
    assert job.attempt == 1
    assert job.routing_key == "dlq.job"
    assert not record.exists()
    assert_clean(captured.out + captured.err, DEPLOY)


def test_credential_500_is_temporary_and_ignores_deploy_token(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    record = tmp_path / "record.json"
    git_bin = write_recording_git(tmp_path / "bin")
    monkeypatch.setenv("GIT_RECORD", str(record))
    configure_logging("debug")
    with fixture_server(core_token(None, status=500)) as core:
        job, state = prepare(
            tmp_path,
            repo_url="https://github.com/example/archived-demo",
            core_url=base_url(core),
            github_api_url="http://127.0.0.1:9",
            deploy_token=DEPLOY,
            git_bin=str(git_bin),
        )
    captured = capsys.readouterr()
    assert state is None
    assert job.status == "queued"
    assert job.error_code == "GIT_CREDENTIAL"
    assert job.attempt == 2
    assert job.exchange == "daas.retry"
    assert not record.exists()
    assert_clean(captured.out + captured.err, DEPLOY)


def test_core_connection_drop_is_temporary(tmp_path: Path) -> None:
    port = closed_port()
    job, state = prepare(
        tmp_path,
        repo_url="file:///demo/missing",
        core_url=f"http://127.0.0.1:{port}",
        github_api_url="http://127.0.0.1:9",
        timeout_sec=2,
    )
    assert state is None
    assert job.status == "queued"
    assert job.error_code == "GIT_CREDENTIAL"
    assert job.attempt == 2


def test_git_timeout_is_temporary(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    record = tmp_path / "record.json"
    git_bin = write_recording_git(tmp_path / "bin")
    monkeypatch.setenv("GIT_RECORD", str(record))
    monkeypatch.setenv("GIT_SLEEP", "1")
    with fixture_server(core_token(None)) as core:
        job, state = prepare(
            tmp_path,
            repo_url="file:///demo/a-checkout",
            core_url=base_url(core),
            github_api_url="http://127.0.0.1:9",
            timeout_sec=1,
            git_bin=str(git_bin),
        )
    assert state is None
    assert job.status == "queued"
    assert job.error_code == "GIT_CLONE"
    assert job.attempt == 2
    assert job.exchange == "daas.retry"


def test_github_api_timeout_does_not_fail_init(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    record = tmp_path / "record.json"
    git_bin = write_recording_git(tmp_path / "bin")
    monkeypatch.setenv("GIT_RECORD", str(record))
    with (
        fixture_server(core_token(None)) as core,
        fixture_server(constant(200, {"archived": True}, delay=3)) as provider,
    ):
        job, state = prepare(
            tmp_path,
            repo_url="https://github.com/example/archived-demo",
            core_url=base_url(core),
            github_api_url=base_url(provider),
            timeout_sec=1,
            git_bin=str(git_bin),
        )
    assert job.status == "running"
    assert state is not None
    assert state.archived is False
    assert state.archived_known is False


def test_auth_stderr_does_not_leak_token(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    record = tmp_path / "record.json"
    git_bin = write_recording_git(tmp_path / "bin")
    monkeypatch.setenv("GIT_RECORD", str(record))
    monkeypatch.setenv("GIT_AUTH_FAIL", "1")
    configure_logging("debug")
    with fixture_server(core_token(TOKEN)) as core, pytest.raises(AnalyzerError) as caught:
        prepare_git(
            tenant_id=TENANT,
            repo_url="https://github.com/example/private",
            dest=tmp_path / "clone",
            target_branch="main",
            target_branch_source="explicit",
            timeout_sec=5,
            github_api_url="http://127.0.0.1:9",
            core_url=base_url(core),
            deploy_token=DEPLOY,
            git_bin=str(git_bin),
        )
    captured = capsys.readouterr()
    assert caught.value.code == "GIT_AUTH"
    assert_clean(caught.value.message, TOKEN, DEPLOY)
    assert_clean(str(caught.value), TOKEN, DEPLOY)
    assert_clean(captured.out + captured.err, TOKEN, DEPLOY)
    cleaned = json.dumps(recorded(record))
    needle = json.dumps(f"{TOKEN}\n")
    cleaned = cleaned.replace(needle, '""')
    assert TOKEN not in cleaned


def test_null_token_uses_deploy_token_via_askpass(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    record = tmp_path / "record.json"
    git_bin = write_recording_git(tmp_path / "bin")
    monkeypatch.setenv("GIT_RECORD", str(record))
    configure_logging("debug")
    with (
        fixture_server(core_token(None)) as core,
        fixture_server(constant(200, {"archived": False})) as provider,
    ):
        job, state = prepare(
            tmp_path,
            repo_url="https://gitlab.com/group/sub/repo.git",
            core_url=base_url(core),
            github_api_url=base_url(provider),
            gitlab_api_url=base_url(provider),
            deploy_token=DEPLOY,
            target_branch="main",
            target_branch_source="explicit",
            git_bin=str(git_bin),
        )
    captured = capsys.readouterr()
    assert job.status == "running"
    assert state is not None
    assert state.archived is False
    assert state.archived_known is True
    rows = recorded(record)
    assert all(row["askpass_out"] == f"{DEPLOY}\n" for row in rows)
    assert all(row["has_deploy_token"] is False for row in rows)
    assert_clean(record_without_askpass(rows), DEPLOY)
    assert_clean(captured.out + captured.err, DEPLOY)
    gitlab_hits = [hit for hit in provider.hits if hit[0].startswith("/projects/")]
    assert [hit[0] for hit in gitlab_hits] == ["/projects/group%2Fsub%2Frepo"]
    assert gitlab_hits[0][1].get("private-token") == DEPLOY


def test_gitlab_without_token_skips_http(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    record = tmp_path / "record.json"
    git_bin = write_recording_git(tmp_path / "bin")
    monkeypatch.setenv("GIT_RECORD", str(record))
    with (
        fixture_server(core_token(None)) as core,
        fixture_server(constant(200, {"archived": True})) as provider,
    ):
        _job, state = prepare(
            tmp_path,
            repo_url="https://gitlab.com/group/repo",
            core_url=base_url(core),
            github_api_url=base_url(provider),
            gitlab_api_url=base_url(provider),
            deploy_token="",
            target_branch="main",
            target_branch_source="explicit",
            git_bin=str(git_bin),
        )
    assert state is not None
    assert state.archived is False
    assert state.archived_known is False
    assert provider.hits == []


def test_other_host_skips_archived_http(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    record = tmp_path / "record.json"
    git_bin = write_recording_git(tmp_path / "bin")
    monkeypatch.setenv("GIT_RECORD", str(record))
    with (
        fixture_server(core_token(TOKEN)) as core,
        fixture_server(constant(200, {"archived": True})) as provider,
    ):
        _job, state = prepare(
            tmp_path,
            repo_url="https://git.example.com/acme/app",
            core_url=base_url(core),
            github_api_url=base_url(provider),
            gitlab_api_url=base_url(provider),
            target_branch="main",
            target_branch_source="explicit",
            git_bin=str(git_bin),
        )
    assert state is not None
    assert state.archived is False
    assert state.archived_known is False
    assert provider.hits == []


def test_www_github_is_not_the_github_api(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    record = tmp_path / "record.json"
    git_bin = write_recording_git(tmp_path / "bin")
    monkeypatch.setenv("GIT_RECORD", str(record))
    with (
        fixture_server(core_token(None)) as core,
        fixture_server(constant(200, {"archived": True})) as provider,
    ):
        _job, state = prepare(
            tmp_path,
            repo_url="https://www.github.com/example/archived-demo",
            core_url=base_url(core),
            github_api_url=base_url(provider),
            gitlab_api_url=base_url(provider),
            target_branch="main",
            target_branch_source="explicit",
            git_bin=str(git_bin),
        )
    assert state is not None
    assert state.archived_known is False
    assert provider.hits == []


def test_explicit_branch_is_kept(tmp_path: Path) -> None:
    source = tmp_path / "repo"
    env = git_env("2026-12-01T00:00:00Z")
    init_repo(source, when="2026-12-01T00:00:00Z")
    run_git(["git", "-C", str(source), "checkout", "-b", "feature"], env)
    (source / "feature.txt").write_text("feature\n", encoding="utf-8")
    run_git(["git", "-C", str(source), "add", "feature.txt"], env)
    run_git(["git", "-C", str(source), "commit", "-m", "feature"], env)
    feature_sha = run_git(["git", "-C", str(source), "rev-parse", "HEAD"], env)
    with (
        fixture_server(core_token(None)) as core,
        fixture_server(constant(200, {"archived": True})) as provider,
    ):
        _job, state = prepare(
            tmp_path,
            repo_url=source.as_uri(),
            core_url=base_url(core),
            github_api_url=base_url(provider),
            target_branch="feature",
            target_branch_source="explicit",
        )
    assert state is not None
    assert state.target_branch == "feature"
    assert state.target_branch_source == "explicit"
    assert state.commit_sha == feature_sha
    assert (tmp_path / "clone" / "feature.txt").is_file()


def test_default_branch_master_stays_default(tmp_path: Path) -> None:
    source = tmp_path / "repo"
    init_repo(source, branch="master", when="2026-12-01T00:00:00Z")
    with fixture_server(core_token(None)) as core:
        _job, state = prepare(
            tmp_path,
            repo_url=source.as_uri(),
            core_url=base_url(core),
            github_api_url="http://127.0.0.1:9",
            target_branch="",
            target_branch_source="default",
        )
    assert state is not None
    assert state.target_branch == "master"
    assert state.target_branch_source == "default"


def test_demo_local_reads_meta_without_provider_http(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    record = tmp_path / "record.json"
    git_bin = write_recording_git(tmp_path / "bin")
    monkeypatch.setenv("GIT_RECORD", str(record))
    monkeypatch.setenv(
        "GIT_WRITE_META",
        '{"archived": false, "last_commit_at": "2026-12-01T00:00:00Z"}',
    )
    with (
        fixture_server(core_token(None)) as core,
        fixture_server(constant(200, {"archived": True})) as provider,
    ):
        _job, state = prepare(
            tmp_path,
            repo_url="https://demo.local/demo/a-checkout",
            core_url=base_url(core),
            github_api_url=base_url(provider),
            gitlab_api_url=base_url(provider),
            target_branch="main",
            target_branch_source="explicit",
            clock=datetime(2026, 12, 2, tzinfo=UTC),
            git_bin=str(git_bin),
        )
    assert state is not None
    assert state.archived is False
    assert state.archived_known is True
    assert state.last_commit_at == datetime(2026, 12, 1, tzinfo=UTC)
    assert state.staleness == "fresh"
    assert provider.hits == []


def test_invalid_meta_json_does_not_fail(tmp_path: Path) -> None:
    source = tmp_path / "demo"
    init_repo(source, when="2020-06-01T00:00:00Z", files={"daas-meta.json": "{\n"})
    with (
        fixture_server(core_token(None)) as core,
        fixture_server(constant(200, {"archived": True})) as provider,
    ):
        job, state = prepare(
            tmp_path,
            repo_url=source.as_uri(),
            core_url=base_url(core),
            github_api_url=base_url(provider),
            gitlab_api_url=base_url(provider),
        )
    assert job.status == "running"
    assert state is not None
    assert state.archived_known is False
    assert state.last_commit_at == datetime(2020, 6, 1, tzinfo=UTC)
    assert provider.hits == []


def test_stale_commit_sets_no_commits(tmp_path: Path) -> None:
    source = tmp_path / "repo"
    init_repo(source, when="2026-12-01T00:00:00Z")
    clock = datetime(2026, 12, 1, tzinfo=UTC) + timedelta(days=91)
    with fixture_server(core_token(None)) as core:
        _job, state = prepare(
            tmp_path,
            repo_url=source.as_uri(),
            core_url=base_url(core),
            github_api_url="http://127.0.0.1:9",
            clock=clock,
        )
    assert state is not None
    assert state.archived is False
    assert state.staleness == "stale"
    assert state.staleness_reason == "no_commits"


def test_cancelled_job_skips_git_and_core(tmp_path: Path) -> None:
    with fixture_server(core_token(TOKEN)) as core:
        job, state = prepare(
            tmp_path,
            job=JobCheckpoint(attempt=2, status="cancelled"),
            repo_url="file:///demo/a-checkout",
            core_url=base_url(core),
            github_api_url="http://127.0.0.1:9",
            timeout_sec=1,
        )
    assert state is None
    assert job.status == "cancelled"
    assert job.attempt == 2
    assert job.error_code is None
    assert core.hits == []


def test_partial_clone_is_removed(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    record = tmp_path / "record.json"
    git_bin = write_recording_git(tmp_path / "bin")
    monkeypatch.setenv("GIT_RECORD", str(record))
    monkeypatch.setenv("GIT_FAIL_ON", "clone")
    with fixture_server(core_token(None)) as core:
        job, state = prepare(
            tmp_path,
            repo_url="https://github.com/example/archived-demo",
            core_url=base_url(core),
            github_api_url="http://127.0.0.1:9",
            target_branch="main",
            target_branch_source="explicit",
            git_bin=str(git_bin),
        )
    assert state is None
    assert job.error_code == "GIT_CLONE"
    assert job.attempt == 1
    assert job.status == "failed"
    assert not (tmp_path / "clone").exists()


def test_invalid_branch_is_not_passed_to_git(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    record = tmp_path / "record.json"
    git_bin = write_recording_git(tmp_path / "bin")
    monkeypatch.setenv("GIT_RECORD", str(record))
    with fixture_server(core_token(None)) as core:
        job, state = prepare(
            tmp_path,
            repo_url="https://github.com/example/archived-demo",
            core_url=base_url(core),
            github_api_url="http://127.0.0.1:9",
            target_branch="--upload-pack=touch",
            target_branch_source="explicit",
            git_bin=str(git_bin),
        )
    assert state is None
    assert job.error_code == "GIT_BRANCH_NOT_FOUND"
    blob = json.dumps(recorded(record))
    assert "upload-pack" not in blob


def test_non_bool_archived_field_is_unknown(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    record = tmp_path / "record.json"
    git_bin = write_recording_git(tmp_path / "bin")
    monkeypatch.setenv("GIT_RECORD", str(record))
    with (
        fixture_server(core_token(None)) as core,
        fixture_server(constant(200, {"archived": "yes"})) as provider,
    ):
        job, state = prepare(
            tmp_path,
            repo_url="https://github.com/example/archived-demo",
            core_url=base_url(core),
            github_api_url=base_url(provider),
            target_branch="main",
            target_branch_source="explicit",
            git_bin=str(git_bin),
        )
    assert job.status == "running"
    assert state is not None
    assert state.archived is False
    assert state.archived_known is False


def test_token_with_newline_is_rejected(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    record = tmp_path / "record.json"
    git_bin = write_recording_git(tmp_path / "bin")
    monkeypatch.setenv("GIT_RECORD", str(record))
    configure_logging("debug")
    secret = "line-one\nline-two"
    with fixture_server(core_token(secret)) as core:
        job, state = prepare(
            tmp_path,
            repo_url="https://gitlab.com/group/repo",
            core_url=base_url(core),
            github_api_url="http://127.0.0.1:9",
            gitlab_api_url="http://127.0.0.1:9",
            deploy_token=DEPLOY,
            git_bin=str(git_bin),
        )
    captured = capsys.readouterr()
    assert state is None
    assert job.status == "failed"
    assert job.error_code == "GIT_CREDENTIAL"
    assert job.attempt == 1
    assert not record.exists()
    assert_clean(captured.out + captured.err, secret, "line-one", "line-two", DEPLOY)


def test_missing_head_symref_is_branch_not_found(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    record = tmp_path / "record.json"
    git_bin = write_recording_git(tmp_path / "bin")
    monkeypatch.setenv("GIT_RECORD", str(record))
    monkeypatch.setenv("GIT_LS_BODY", "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\trefs/heads/main\n")
    with fixture_server(core_token(None)) as core:
        job, state = prepare(
            tmp_path,
            repo_url="https://github.com/example/archived-demo",
            core_url=base_url(core),
            github_api_url="http://127.0.0.1:9",
            git_bin=str(git_bin),
        )
    assert state is None
    assert job.error_code == "GIT_BRANCH_NOT_FOUND"
    assert job.attempt == 1
