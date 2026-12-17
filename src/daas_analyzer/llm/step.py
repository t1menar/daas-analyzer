"""Шаг схемы: бюджет токенов, потолок и журнал вызовов."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any

from daas_analyzer.config import Settings
from daas_analyzer.domain.errors import (
    LlmFailure,
    StepTokenCeiling,
    TokenBudgetExceeded,
    apply_failure,
)
from daas_analyzer.domain.models import JobCheckpoint, StepCheckpoint
from daas_analyzer.llm.client import ChatMessage, ChatResult, LlmClient


def step_ceiling(settings: Settings, step_code: str) -> int:
    """Потолок токенов шага из env. Неизвестный шаг не подменяется нулем."""

    ceilings = {
        "project_map": settings.step_token_ceiling_project_map,
        "modules": settings.step_token_ceiling_modules,
        "api": settings.step_token_ceiling_api,
        "integrations": settings.step_token_ceiling_integrations,
        "documentation": settings.step_token_ceiling_documentation,
        "chunks": settings.step_token_ceiling_chunks,
    }
    return ceilings[step_code]


def execute_step(
    job: JobCheckpoint,
    client: LlmClient,
    *,
    step_code: str,
    role: str,
    messages: Sequence[ChatMessage],
    schema: Mapping[str, Any],
    schema_name: str,
    fixture_key: str = "",
    routing_key: str = "job.init",
    max_attempts: int | None = None,
    budget: int | None = None,
) -> JobCheckpoint:
    """Вызывает модель и либо помечает шаг succeeded, либо классифицирует ошибку."""

    settings = client.settings
    attempts = settings.job_max_attempts if max_attempts is None else max_attempts
    limit = settings.init_token_budget if budget is None else budget
    if job.token_usage >= limit:
        return apply_failure(
            job,
            TokenBudgetExceeded(),
            max_attempts=attempts,
            routing_key=routing_key,
        )
    try:
        result = client.complete(
            role=role,
            messages=messages,
            schema_name=schema_name,
            schema=schema,
            fixture_key=fixture_key,
        )
    except LlmFailure as exc:
        job.steps[step_code] = StepCheckpoint(
            step_code=step_code,
            status="failed",
            output={},
            token_usage=0,
            calls=exc.calls,
        )
        return apply_failure(job, exc, max_attempts=attempts, routing_key=routing_key)
    tokens = result.usage.total_tokens
    if tokens > step_ceiling(settings, step_code):
        _remember(job, step_code, "failed", result, tokens)
        return apply_failure(
            job,
            StepTokenCeiling(),
            max_attempts=attempts,
            routing_key=routing_key,
        )
    if job.token_usage + tokens > limit:
        _remember(job, step_code, "failed", result, tokens)
        return apply_failure(
            job,
            TokenBudgetExceeded(),
            max_attempts=attempts,
            routing_key=routing_key,
        )
    _remember(job, step_code, "succeeded", result, tokens)
    job.token_usage += tokens
    if job.status in {"queued", "running", "waiting_llm"}:
        job.status = "running"
    return job


def _remember(
    job: JobCheckpoint,
    step_code: str,
    status: str,
    result: ChatResult,
    tokens: int,
) -> None:
    job.steps[step_code] = StepCheckpoint(
        step_code=step_code,
        status=status,
        output={
            "usage_estimated": result.usage.estimated,
            "content": dict(result.content),
            "tokens": tokens,
        },
        token_usage=tokens,
        calls=result.calls,
    )
