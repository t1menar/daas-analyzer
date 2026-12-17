"""Шаг схемы: бюджет токенов, потолок, чекпоинт и журнал вызовов."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping, Sequence
from typing import Any

from daas_analyzer.config import Settings
from daas_analyzer.domain.errors import (
    AnalyzerError,
    LlmFailure,
    StepTokenCeiling,
    TokenBudgetExceeded,
    apply_failure,
)
from daas_analyzer.domain.models import JobCheckpoint, StepCheckpoint
from daas_analyzer.llm.client import ChatMessage, ChatResult, LlmClient
from daas_analyzer.log import get_logger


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


def canonical_input_hash(
    *,
    commit_sha: str,
    schema_name: str,
    messages: Sequence[ChatMessage],
) -> str:
    """SHA-256 канонического JSON: sha коммита, имя схемы и сообщения по порядку."""

    document = {
        "commit_sha": commit_sha,
        "schema_name": schema_name,
        "messages": [{"role": item.role, "content": item.content} for item in messages],
    }
    payload = json.dumps(document, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def checkpoint_reusable(step: StepCheckpoint | None, input_hash: str | None) -> bool:
    """True, если шаг уже succeeded и input_hash совпал."""

    if step is None or not input_hash or not step.input_hash:
        return False
    return step.status == "succeeded" and step.input_hash == input_hash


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
    input_hash: str | None = None,
) -> JobCheckpoint:
    """Вызывает модель либо возвращает succeeded-чекпоинт с тем же input_hash."""

    if checkpoint_reusable(job.steps.get(step_code), input_hash):
        get_logger().info(
            "Шаг пропущен, чекпоинт совпал",
            event_type="step_checkpoint",
            step=step_code,
            job_id=job.job_id,
            schema=schema_name,
            input_hash=input_hash,
        )
        return job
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
            input_hash=input_hash,
            error_code=exc.code,
            error_message=exc.message,
        )
        return apply_failure(job, exc, max_attempts=attempts, routing_key=routing_key)
    tokens = result.usage.total_tokens
    if tokens > step_ceiling(settings, step_code):
        ceiling = StepTokenCeiling()
        _remember(job, step_code, "failed", result, tokens, input_hash, ceiling)
        return apply_failure(
            job,
            ceiling,
            max_attempts=attempts,
            routing_key=routing_key,
        )
    if job.token_usage + tokens > limit:
        exceeded = TokenBudgetExceeded()
        _remember(job, step_code, "failed", result, tokens, input_hash, exceeded)
        return apply_failure(
            job,
            exceeded,
            max_attempts=attempts,
            routing_key=routing_key,
        )
    _remember(job, step_code, "succeeded", result, tokens, input_hash, None)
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
    input_hash: str | None,
    error: AnalyzerError | None,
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
        input_hash=input_hash,
        error_code=None if error is None else error.code,
        error_message=None if error is None else error.message,
    )
