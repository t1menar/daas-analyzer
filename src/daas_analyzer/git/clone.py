"""Shallow clone репозитория сервиса."""

from __future__ import annotations

import os
import subprocess
from pathlib import Path

from daas_analyzer.domain.errors import GitClone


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
