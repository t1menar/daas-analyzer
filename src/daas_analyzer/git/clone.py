"""Клонирование, ветка, archived и учётные данные git."""

from __future__ import annotations

import json
import os
import re
import shutil
import subprocess
import tempfile
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from urllib.parse import quote, urlsplit, urlunsplit

import httpx

from daas_analyzer.config import normalize_secret
from daas_analyzer.domain.errors import GitAuth, GitBranchNotFound, GitClone, GitCredential
from daas_analyzer.domain.models import ServiceGitState
from daas_analyzer.log import get_logger


def clone_repository(
    repo_url: str,
    dest: Path,
    *,
    timeout_sec: int,
    git_bin: str = "git",
) -> None:
    """Клонирует depth 1. stderr git в ошибку и лог не копируется."""

    env = os.environ.copy()
    env["GIT_TERMINAL_PROMPT"] = "0"
    env.pop("GIT_ASKPASS", None)
    try:
        completed = subprocess.run(
            [git_bin, "clone", "--depth", "1", repo_url, os.fspath(dest)],
            capture_output=True,
            timeout=timeout_sec,
            check=False,
            env=env,
        )
    except subprocess.TimeoutExpired:
        raise GitClone("Клонирование прервано по таймауту", temporary=True) from None
    if completed.returncode != 0:
        raise GitClone("Клонирование завершилось с ненулевым кодом", temporary=False) from None


_BRANCH = re.compile(r"^[A-Za-z0-9._/-]+$")
_SHA = re.compile(r"^[0-9a-fA-F]{40}$")
_SECRET_ENV = (
    "DAAS_TOKEN_ENCRYPTION_KEY",
    "DAAS_TOKEN_ENCRYPTION_KEY_PREVIOUS",
    "DAAS_GIT_DEPLOY_TOKEN",
    "DAAS_LLM_API_KEY",
    "DAAS_QDRANT_API_KEY",
)
_AUTH_MARKERS = (
    "Authentication failed",
    "could not read Username",
    "could not read Password",
    "Invalid username or password",
    "HTTP Basic: Access denied",
)
_TEMPORARY_HTTP = frozenset({408, 429, 500, 502, 503, 504})
_GIT_SCHEMES = frozenset({"http", "https", "file"})


def staleness_for(
    *,
    archived: bool,
    archived_known: bool,
    last_commit_at: datetime | None,
    now: datetime,
    stale_after_days: int,
) -> tuple[str, str | None]:
    """archived важнее даты. Порог строгий: старше N дней."""

    if archived and archived_known:
        return "stale", "archived"
    if last_commit_at is not None:
        age = now.astimezone(UTC) - last_commit_at.astimezone(UTC)
        if age > timedelta(days=stale_after_days):
            return "stale", "no_commits"
    return "fresh", None


def sanitize_git_url(url: str) -> str:
    """Убирает userinfo, чтобы токен не попал в argv git."""

    parts = urlsplit(url)
    if parts.scheme == "file" or parts.hostname is None:
        return url
    host = f"[{parts.hostname}]" if ":" in parts.hostname else parts.hostname
    netloc = host if parts.port is None else f"{host}:{parts.port}"
    return urlunsplit((parts.scheme, netloc, parts.path, parts.query, ""))


def parse_ls_remote(text: str) -> tuple[str | None, dict[str, str]]:
    """Имя ветки из symref HEAD и sha по полному ref."""

    default: str | None = None
    refs: dict[str, str] = {}
    for raw in text.splitlines():
        line = raw.strip()
        if line.startswith("ref:"):
            ref, target = _symref(line[4:].strip())
            if target == "HEAD" and ref.startswith("refs/heads/"):
                default = ref.removeprefix("refs/heads/")
            continue
        sha, separator, ref = line.partition("\t")
        if separator and _SHA.fullmatch(sha):
            refs[ref] = sha
    return default, refs


def prepare_git(
    *,
    tenant_id: str,
    repo_url: str,
    dest: Path,
    target_branch: str,
    target_branch_source: str,
    timeout_sec: int,
    github_api_url: str,
    core_url: str = "http://core:8080",
    deploy_token: str = "",
    gitlab_api_url: str = "https://gitlab.com/api/v4",
    stale_after_days: int = 90,
    clock: datetime | None = None,
    git_bin: str = "git",
) -> ServiceGitState:
    """ls-remote, shallow clone, archived и дата коммита. Токен только в askpass."""

    safe_url = _public_url(repo_url)
    parts = urlsplit(safe_url)
    get_logger().info(
        "Подготовка git",
        event_type="git_prepare",
        tenant_id=tenant_id,
        repo_scheme=parts.scheme,
        repo_host=parts.hostname or "",
    )
    timeout = httpx.Timeout(timeout_sec)
    with httpx.Client(timeout=timeout, follow_redirects=False, trust_env=False) as client:
        token = _credential(
            client,
            core_url=core_url,
            tenant_id=tenant_id,
            deploy_token=normalize_secret(deploy_token),
        )
        with tempfile.TemporaryDirectory(prefix="daas-askpass-") as raw_dir:
            askpass = _write_askpass(Path(raw_dir), token) if token else None
            default_name, refs = parse_ls_remote(
                _run_git(
                    ["ls-remote", "--symref", safe_url],
                    timeout_sec=timeout_sec,
                    git_bin=git_bin,
                    askpass=askpass,
                )
            )
            branch, source, sha = _resolve_branch(
                default_name,
                refs,
                target_branch,
                target_branch_source,
            )
            if dest.exists():
                shutil.rmtree(dest)
            _run_git(
                [
                    "clone",
                    "--depth",
                    "1",
                    "--branch",
                    branch,
                    "--single-branch",
                    safe_url,
                    os.fspath(dest),
                ],
                timeout_sec=timeout_sec,
                git_bin=git_bin,
                askpass=askpass,
            )
            archived, known, meta_date, date_from_file = _archived_state(
                client,
                repo_url=safe_url,
                dest=dest,
                token=token,
                github_api_url=github_api_url,
                gitlab_api_url=gitlab_api_url,
            )
            if date_from_file:
                last_commit_at = meta_date
            else:
                last_commit_at = _commit_date(
                    dest,
                    branch,
                    timeout_sec=timeout_sec,
                    git_bin=git_bin,
                    askpass=askpass,
                )
    now = datetime.now(UTC) if clock is None else clock.astimezone(UTC)
    staleness, reason = staleness_for(
        archived=archived,
        archived_known=known,
        last_commit_at=last_commit_at,
        now=now,
        stale_after_days=stale_after_days,
    )
    get_logger().info(
        "Репозиторий подготовлен",
        event_type="git_ready",
        tenant_id=tenant_id,
        branch=branch,
        branch_source=source,
        archived=archived,
        archived_known=known,
        staleness=staleness,
    )
    return ServiceGitState(
        target_branch=branch,
        target_branch_source=source,
        archived=archived,
        archived_known=known,
        last_commit_at=last_commit_at,
        commit_sha=sha,
        staleness=staleness,
        staleness_reason=reason,
    )


def _public_url(url: str) -> str:
    if url.startswith("-") or "\n" in url or "\r" in url or "\x00" in url:
        raise GitClone("Адрес репозитория не разбирается", temporary=False)
    safe = sanitize_git_url(url)
    if urlsplit(safe).scheme.lower() not in _GIT_SCHEMES:
        raise GitClone("Схема адреса репозитория не поддерживается", temporary=False)
    return safe


def _symref(body: str) -> tuple[str, str]:
    ref, separator, target = body.partition("\t")
    if separator:
        return ref.strip(), target.strip()
    pieces = body.split()
    if len(pieces) < 2:
        return body, ""
    return pieces[0], pieces[-1]


def _valid_branch(name: str) -> bool:
    return bool(_BRANCH.fullmatch(name)) and ".." not in name


def _resolve_branch(
    default_name: str | None,
    refs: dict[str, str],
    target_branch: str,
    source: str,
) -> tuple[str, str, str]:
    branch = target_branch
    if source == "default" and branch == "":
        branch = default_name or ""
    if not _valid_branch(branch):
        raise GitBranchNotFound()
    sha = refs.get(f"refs/heads/{branch}")
    if sha is None:
        raise GitBranchNotFound()
    return branch, source, sha


def _accept_token(token: str) -> str | None:
    if token == "":
        return None
    if any(char in token for char in "\r\n\x00"):
        raise GitCredential("Токен git отклонён", temporary=False)
    return token


def _credential(
    client: httpx.Client,
    *,
    core_url: str,
    tenant_id: str,
    deploy_token: str,
) -> str | None:
    url = f"{core_url.rstrip('/')}/internal/tenants/{quote(tenant_id, safe='')}/git-credential"
    try:
        response = client.get(url)
    except httpx.TimeoutException:
        raise GitCredential("Таймаут запроса учётных данных git", temporary=True) from None
    except httpx.HTTPError:
        raise GitCredential("Обрыв запроса учётных данных git", temporary=True) from None
    if response.status_code != 200:
        temporary = response.status_code in _TEMPORARY_HTTP
        message = (
            "Core временно не отдал учётные данные git"
            if temporary
            else "Core не отдал учётные данные git"
        )
        raise GitCredential(message, temporary=temporary)
    payload = _json_object(response)
    if payload is None or "token" not in payload:
        raise GitCredential("Ответ core с учётными данными не разобран", temporary=False)
    token = payload["token"]
    if token is None or token == "":
        return _accept_token(deploy_token)
    if not isinstance(token, str):
        raise GitCredential("Ответ core с учётными данными не разобран", temporary=False)
    return _accept_token(token)


def _json_object(response: httpx.Response) -> dict[str, Any] | None:
    if not response.content:
        return None
    try:
        parsed = response.json()
    except json.JSONDecodeError:
        return None
    if isinstance(parsed, dict):
        return parsed
    return None


def _write_askpass(directory: Path, token: str) -> Path:
    path = directory / "askpass"
    path.write_text(
        "#!/usr/bin/env python3\n"
        "import sys\n"
        "prompt = sys.argv[1] if len(sys.argv) > 1 else ''\n"
        "if 'username' in prompt.lower():\n"
        "    sys.stdout.write('git\\n')\n"
        "else:\n"
        f"    sys.stdout.write({token!r} + '\\n')\n",
        encoding="utf-8",
    )
    path.chmod(0o700)
    return path


def _git_env(askpass: Path | None) -> dict[str, str]:
    env = os.environ.copy()
    for name in _SECRET_ENV:
        env.pop(name, None)
    env["GIT_TERMINAL_PROMPT"] = "0"
    env["LC_ALL"] = "C"
    env["LANG"] = "C"
    env["GIT_CONFIG_COUNT"] = "1"
    env["GIT_CONFIG_KEY_0"] = "credential.helper"
    env["GIT_CONFIG_VALUE_0"] = ""
    if askpass is None:
        env.pop("GIT_ASKPASS", None)
    else:
        env["GIT_ASKPASS"] = os.fspath(askpass)
    return env


def _run_git(
    args: list[str],
    *,
    timeout_sec: int,
    git_bin: str,
    askpass: Path | None,
) -> str:
    command = next((item for item in args if item in {"ls-remote", "clone", "log"}), "git")
    get_logger().debug("Команда git", event_type="git_exec", command=command)
    try:
        completed = subprocess.run(
            [git_bin, *args],
            capture_output=True,
            timeout=timeout_sec,
            check=False,
            env=_git_env(askpass),
            text=True,
            encoding="utf-8",
            errors="replace",
        )
    except subprocess.TimeoutExpired:
        raise GitClone("Команда git прервана по таймауту", temporary=True) from None
    except OSError:
        raise GitClone("Команда git не запустилась", temporary=False) from None
    if completed.returncode != 0:
        _raise_git_failure(completed.returncode, completed.stderr)
    return completed.stdout


def _raise_git_failure(returncode: int, stderr: str) -> None:
    if returncode == 128 and any(marker in stderr for marker in _AUTH_MARKERS):
        raise GitAuth()
    raise GitClone("Команда git завершилась с ненулевым кодом", temporary=False)


def _commit_date(
    dest: Path,
    branch: str,
    *,
    timeout_sec: int,
    git_bin: str,
    askpass: Path | None,
) -> datetime:
    text = _run_git(
        ["-C", os.fspath(dest), "log", "-1", "--format=%cI", branch],
        timeout_sec=timeout_sec,
        git_bin=git_bin,
        askpass=askpass,
    )
    parsed = _parse_time(text)
    if parsed is None:
        raise GitClone("Дата коммита не разобрана", temporary=False)
    return parsed


def _parse_time(value: str) -> datetime | None:
    text = value.strip()
    if not text:
        return None
    if text.endswith("Z"):
        text = f"{text[:-1]}+00:00"
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        return None
    return parsed.astimezone(UTC)


def _archived_state(
    client: httpx.Client,
    *,
    repo_url: str,
    dest: Path,
    token: str | None,
    github_api_url: str,
    gitlab_api_url: str,
) -> tuple[bool, bool, datetime | None, bool]:
    if _meta_source(repo_url):
        return _read_meta(dest)
    github = _github_slug(repo_url)
    if github is not None:
        owner, repo = github
        url = f"{github_api_url.rstrip('/')}/repos/{quote(owner, safe='')}/{quote(repo, safe='')}"
        archived, known = _archived_http(client, url, headers=None)
        return archived, known, None, False
    project = _gitlab_project(repo_url)
    if project is not None and token:
        url = f"{gitlab_api_url.rstrip('/')}/projects/{quote(project, safe='')}"
        archived, known = _archived_http(client, url, headers={"PRIVATE-TOKEN": token})
        return archived, known, None, False
    return False, False, None, False


def _meta_source(url: str) -> bool:
    parts = urlsplit(url)
    return parts.scheme == "file" or (parts.hostname or "").lower() == "demo.local"


def _github_slug(url: str) -> tuple[str, str] | None:
    parts = urlsplit(url)
    if parts.scheme not in {"http", "https"}:
        return None
    if (parts.hostname or "").lower() != "github.com":
        return None
    segments = _repo_segments(parts.path)
    if len(segments) != 2:
        return None
    return segments[0], segments[1]


def _gitlab_project(url: str) -> str | None:
    parts = urlsplit(url)
    if parts.scheme not in {"http", "https"}:
        return None
    if (parts.hostname or "").lower() != "gitlab.com":
        return None
    segments = _repo_segments(parts.path)
    if not segments:
        return None
    return "/".join(segments)


def _repo_segments(path: str) -> list[str]:
    text = path.strip("/")
    if text.endswith(".git"):
        text = text[:-4]
    return [item for item in text.split("/") if item not in {"", ".", ".."}]


def _archived_http(
    client: httpx.Client,
    url: str,
    *,
    headers: dict[str, str] | None,
) -> tuple[bool, bool]:
    try:
        response = client.get(url, headers=headers)
    except httpx.HTTPError:
        return False, False
    if response.status_code != 200:
        return False, False
    payload = _json_object(response)
    if payload is None or not isinstance(payload.get("archived"), bool):
        return False, False
    return bool(payload["archived"]), True


def _read_meta(dest: Path) -> tuple[bool, bool, datetime | None, bool]:
    path = dest / "daas-meta.json"
    if not path.is_file():
        return False, False, None, False
    try:
        loaded = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError):
        get_logger().warning("Файл daas-meta.json не разобран", event_type="git_meta")
        return False, False, None, False
    if not isinstance(loaded, dict):
        return False, False, None, False
    archived = False
    known = False
    if isinstance(loaded.get("archived"), bool):
        archived = bool(loaded["archived"])
        known = True
    raw_date = loaded.get("last_commit_at")
    if isinstance(raw_date, str):
        parsed = _parse_time(raw_date)
        if parsed is not None:
            return archived, known, parsed, True
    return archived, known, None, False
