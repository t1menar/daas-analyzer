"""AC-ANALYZER-023: отсутствующий file-репозиторий дает постоянный GIT_CLONE."""

from __future__ import annotations

from pathlib import Path

import pytest

from daas_analyzer.domain.errors import GitClone
from daas_analyzer.domain.models import JobCheckpoint
from daas_analyzer.git.clone import clone_repository
from daas_analyzer.pipelines.init import clone_for_init


def test_ac_analyzer_023_missing_directory_does_not_grow_attempt(tmp_path: Path) -> None:
    dest = tmp_path / "clone"
    job = JobCheckpoint(attempt=1, status="running")
    result = clone_for_init(job, "file:///demo/missing", dest, timeout_sec=30)
    assert result.status == "failed"
    assert result.error_code == "GIT_CLONE"
    assert result.attempt == 1
    assert result.exchange == "daas.dlx"
    assert result.routing_key == "dlq.job"
    assert result.sse_event == "job.failed"
    assert not dest.exists()


def test_git_timeout_is_temporary_and_grows_attempt(tmp_path: Path) -> None:
    git_bin = tmp_path / "git"
    git_bin.write_text("#!/usr/bin/env python3\nimport time\ntime.sleep(30)\n", encoding="utf-8")
    git_bin.chmod(0o755)
    dest = tmp_path / "clone"
    job = JobCheckpoint(attempt=1, status="running")
    result = clone_for_init(
        job,
        "file:///demo/missing",
        dest,
        timeout_sec=1,
        git_bin=str(git_bin),
    )
    assert result.status == "queued"
    assert result.error_code == "GIT_CLONE"
    assert result.attempt == 2
    assert result.exchange == "daas.retry"
    assert result.routing_key == "job.init"
    assert result.sse_event == "job.queued"


def test_failed_clone_removes_partial_directory(tmp_path: Path) -> None:
    git_bin = tmp_path / "git"
    git_bin.write_text(
        "#!/usr/bin/env python3\n"
        "import pathlib, sys\n"
        "pathlib.Path(sys.argv[-1]).mkdir()\n"
        "raise SystemExit(9)\n",
        encoding="utf-8",
    )
    git_bin.chmod(0o755)
    dest = tmp_path / "partial"
    job = clone_for_init(
        JobCheckpoint(attempt=1),
        "file:///demo/missing",
        dest,
        timeout_sec=5,
        git_bin=str(git_bin),
    )
    assert job.error_code == "GIT_CLONE"
    assert not dest.exists()


def test_successful_clone_keeps_attempt(tmp_path: Path) -> None:
    git_bin = tmp_path / "git"
    git_bin.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    git_bin.chmod(0o755)
    job = JobCheckpoint(attempt=4, status="running")
    result = clone_for_init(
        job,
        "file:///demo/a-checkout",
        tmp_path / "ok",
        timeout_sec=5,
        git_bin=str(git_bin),
    )
    assert result.status == "running"
    assert result.error_code is None
    assert result.attempt == 4


def test_git_stderr_is_not_copied_into_the_error(tmp_path: Path) -> None:
    git_bin = tmp_path / "git"
    git_bin.write_text(
        "#!/bin/sh\necho secret-token-value >&2\nexit 7\n",
        encoding="utf-8",
    )
    git_bin.chmod(0o755)
    with pytest.raises(GitClone) as exc:
        clone_repository(
            "file:///demo/missing",
            tmp_path / "clone",
            timeout_sec=5,
            git_bin=str(git_bin),
        )
    assert exc.value.code == "GIT_CLONE"
    assert exc.value.temporary is False
    assert "secret-token-value" not in exc.value.message
    assert "secret-token-value" not in str(exc.value)
