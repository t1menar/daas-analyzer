"""Пайплайн инициализации."""

from __future__ import annotations

import shutil
from datetime import datetime
from pathlib import Path

from daas_analyzer.domain.errors import AnalyzerError, apply_failure
from daas_analyzer.domain.models import JobCheckpoint, ServiceGitState
from daas_analyzer.git.clone import clone_repository, prepare_git
from daas_analyzer.log import get_logger


def clone_for_init(
    job: JobCheckpoint,
    repo_url: str,
    dest: Path,
    *,
    timeout_sec: int,
    git_bin: str = "git",
    max_attempts: int = 5,
    routing_key: str = "job.init",
) -> JobCheckpoint:
    """Клонирует репозиторий job. Ненулевой git без таймаута не растит attempt."""

    try:
        clone_repository(repo_url, dest, timeout_sec=timeout_sec, git_bin=git_bin)
    except AnalyzerError as exc:
        if dest.exists():
            shutil.rmtree(dest)
        return apply_failure(
            job,
            exc,
            max_attempts=max_attempts,
            routing_key=routing_key,
        )
    return job


def prepare_git_for_init(
    job: JobCheckpoint,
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
    max_attempts: int = 5,
    routing_key: str = "job.init",
) -> tuple[JobCheckpoint, ServiceGitState | None]:
    """Готовит git для init. Отмена ничего не меняет. Ошибка не пишет last_commit_at."""

    if job.status == "cancelled":
        return job, None
    try:
        state = prepare_git(
            tenant_id=tenant_id,
            repo_url=repo_url,
            dest=dest,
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
    except AnalyzerError as exc:
        if dest.exists():
            shutil.rmtree(dest)
        get_logger().error(
            exc.message,
            code=exc.code,
            event_type="git_failed",
            tenant_id=tenant_id,
        )
        failed = apply_failure(
            job,
            exc,
            max_attempts=max_attempts,
            routing_key=routing_key,
        )
        return failed, None
    return job, state
