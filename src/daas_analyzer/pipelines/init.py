"""Пайплайн инициализации."""

from __future__ import annotations

import shutil
from collections.abc import Callable, Mapping, Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Protocol

from daas_analyzer.domain.errors import AnalyzerError, apply_failure
from daas_analyzer.domain.models import (
    JobCheckpoint,
    ServiceGitState,
    ServiceGitTarget,
    StepCheckpoint,
)
from daas_analyzer.git.clone import clone_repository, prepare_git
from daas_analyzer.llm.client import ChatMessage, LlmClient
from daas_analyzer.llm.step import canonical_input_hash, checkpoint_reusable, execute_step
from daas_analyzer.log import get_logger

INIT_STEP_CODES = (
    "project_map",
    "modules",
    "api",
    "integrations",
    "documentation",
    "chunks",
)


class StepStore(Protocol):
    """Чтение и запись чекпоинта. Реализация не обязана быть памятью."""

    def load(self, job_id: str) -> Mapping[str, StepCheckpoint]: ...

    def save(self, job_id: str, service_id: str, step: StepCheckpoint) -> None: ...


class StepPlan:
    """Вход одного шага. Поля заполняет вызывающий, порядок проверяет resume."""

    def __init__(
        self,
        *,
        step_code: str,
        schema_name: str,
        role: str,
        messages: tuple[ChatMessage, ...],
        schema: Mapping[str, Any],
        commit_sha: str,
        fixture_key: str = "",
    ) -> None:
        self.step_code = step_code
        self.schema_name = schema_name
        self.role = role
        self.messages = messages
        self.schema = schema
        self.commit_sha = commit_sha
        self.fixture_key = fixture_key


def resume_init_steps(
    job: JobCheckpoint,
    client: LlmClient,
    plans: Sequence[StepPlan],
    store: StepStore,
    *,
    routing_key: str = "job.init",
    max_attempts: int | None = None,
    budget: int | None = None,
    clock: Callable[[], datetime] | None = None,
) -> JobCheckpoint:
    """Продолжает шаги init. succeeded с тем же input_hash модель не вызывает."""

    if job.job_id == "" or job.service_id == "":
        raise ValueError("У job нет идентификатора для чекпоинта")
    _ensure_order(plans)
    for code, step in store.load(job.job_id).items():
        job.steps[code] = step
    settings = client.settings
    attempts = settings.job_max_attempts if max_attempts is None else max_attempts
    limit = settings.init_token_budget if budget is None else budget

    def run(plan: StepPlan, digest: str) -> JobCheckpoint:
        return execute_step(
            job,
            client,
            step_code=plan.step_code,
            role=plan.role,
            messages=plan.messages,
            schema=plan.schema,
            schema_name=plan.schema_name,
            fixture_key=plan.fixture_key,
            routing_key=routing_key,
            max_attempts=attempts,
            budget=limit,
            input_hash=digest,
        )

    for plan in plans:
        digest = canonical_input_hash(
            commit_sha=plan.commit_sha,
            schema_name=plan.schema_name,
            messages=plan.messages,
        )
        if checkpoint_reusable(job.steps.get(plan.step_code), digest):
            run(plan, digest)
            continue
        if job.token_usage >= limit:
            return run(plan, digest)
        started_at = _moment(clock)
        store.save(
            job.job_id,
            job.service_id,
            StepCheckpoint(
                step_code=plan.step_code,
                status="running",
                output={},
                token_usage=0,
                calls=(),
                input_hash=digest,
                started_at=started_at,
            ),
        )
        run(plan, digest)
        current = job.steps.get(plan.step_code)
        if current is None or current.status == "running":
            return job
        current.started_at = started_at
        current.finished_at = _moment(clock)
        store.save(job.job_id, job.service_id, current)
        if current.status != "succeeded":
            return job
    return job


def _ensure_order(plans: Sequence[StepPlan]) -> None:
    if not plans:
        return
    indexes: list[int] = []
    for plan in plans:
        try:
            indexes.append(INIT_STEP_CODES.index(plan.step_code))
        except ValueError:
            raise ValueError("Порядок шагов init нарушен") from None
    expected = list(range(indexes[0], indexes[0] + len(indexes)))
    if indexes != expected:
        raise ValueError("Порядок шагов init нарушен")


class GitSession(Protocol):
    """Минимум, который нужен подготовке git внутри потребителя."""

    message: Any
    acked: bool

    def cancelled(self) -> bool: ...

    def load_service(self) -> ServiceGitTarget | None: ...


def run_init_job(
    message: Any,
    session: GitSession,
    *,
    settings: Any,
    core_url: str,
    git_bin: str,
    checkout_root: Path,
    clock: datetime | None = None,
) -> None:
    """Готовит git после ack. Отмена до clone ничего не вызывает. Каталог удаляется."""

    if session.cancelled():
        return
    target = session.load_service()
    if session.cancelled():
        return
    if target is None:
        raise AnalyzerError("UNHANDLED", "Сервис job не найден")
    dest = checkout_root / str(message.job_id)
    try:
        prepare_git(
            tenant_id=str(message.tenant_id),
            repo_url=target.repo_url,
            dest=dest,
            target_branch=target.target_branch,
            target_branch_source=target.target_branch_source,
            timeout_sec=int(settings.git_http_timeout_sec),
            github_api_url=str(settings.github_api_url),
            core_url=core_url,
            deploy_token=str(settings.git_deploy_token),
            stale_after_days=int(settings.stale_after_days),
            clock=settings.clock_now if clock is None else clock,
            git_bin=git_bin,
        )
    except AnalyzerError:
        if session.cancelled():
            return
        raise
    finally:
        if dest.exists():
            shutil.rmtree(dest, ignore_errors=True)


def _moment(clock: Callable[[], datetime] | None) -> datetime:
    moment = datetime.now(UTC) if clock is None else clock()
    if moment.tzinfo is None:
        raise ValueError("Часы чекпоинта должны быть с временной зоной")
    return moment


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
