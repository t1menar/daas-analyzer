"""Пайплайн инициализации."""

from __future__ import annotations

import shutil
from pathlib import Path

from daas_analyzer.domain.errors import AnalyzerError, apply_failure
from daas_analyzer.domain.models import JobCheckpoint
from daas_analyzer.git.clone import clone_repository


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
