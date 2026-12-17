"""Шаг triage: класс diff, схема FAST и сдвиг sha для cosmetic."""

from __future__ import annotations

import json
from collections.abc import Callable, Mapping, Sequence
from datetime import datetime
from pathlib import Path
from typing import Any, Protocol

from daas_analyzer.domain.errors import (
    AnalyzerError,
    LlmFailure,
    LlmSchema,
    TokenBudgetExceeded,
    apply_failure,
)
from daas_analyzer.domain.models import JobCheckpoint
from daas_analyzer.llm.client import ChatMessage, LlmClient, estimate_tokens
from daas_analyzer.log import get_logger
from daas_analyzer.pipelines.steps.documentation import DocumentationWriter
from daas_analyzer.pipelines.steps.integrations import (
    IntegrationRequest,
    IntegrationWriter,
    StepStore,
    sanitize_text,
)
from daas_analyzer.pipelines.update import run_update

DIFF_BYTE_LIMIT = 512 * 1024
TRIAGE_TOKEN_LIMIT = 8000
_SCHEMA_PATH = Path(__file__).with_name("triage.schema.json")
_PACKAGE = Path(__file__).resolve().parents[2]
_SYSTEM_PROMPT_PATH = _PACKAGE / "prompts" / "system.md"
_TRIAGE_PROMPT_PATH = _PACKAGE / "prompts" / "triage.md"
_SCHEMA_CACHE: dict[str, Any] | None = None
_FORCED_REASON = "Оценка входа больше 8000 токенов"


class DocumentedHead(Protocol):
    """Запись head в last_documented_sha. Разделы этот вызов не меняет."""

    def advance_documented_sha(self, service_id: str, head_sha: str) -> None: ...


class ChangedFile:
    """Один файл diff: путь, статус и текст."""

    def __init__(self, *, path: str, status: str, diff: str) -> None:
        self.path = path
        self.status = status
        self.diff = diff


def load_triage_schema() -> dict[str, Any]:
    """Схема triage из контракта. Файл совпадает со спекой."""

    global _SCHEMA_CACHE
    if _SCHEMA_CACHE is None:
        loaded = json.loads(_SCHEMA_PATH.read_text(encoding="utf-8"))
        if not isinstance(loaded, dict):
            raise ValueError("Схема triage не объект")
        _SCHEMA_CACHE = loaded
    return _SCHEMA_CACHE


def build_triage_messages(
    files: Sequence[ChangedFile],
    sections: Sequence[str],
) -> tuple[ChatMessage, ...]:
    """System из system.md. User несёт правила triage, потолок и JSON входа."""

    payload = {
        "schema": "triage",
        "token_ceiling": TRIAGE_TOKEN_LIMIT,
        "input": {"files": _pack(files), "sections": _slugs(sections)},
    }
    user = (
        _triage_prompt().rstrip("\n")
        + "\n"
        + json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    )
    return (ChatMessage("system", _system_prompt()), ChatMessage("user", user))


def run_triage(
    job: JobCheckpoint,
    client: LlmClient,
    files: Sequence[ChangedFile],
    *,
    sections: Mapping[str, str],
    request: IntegrationRequest,
    head: DocumentedHead | None = None,
    writer: IntegrationWriter | None = None,
    store: StepStore | None = None,
    documents: DocumentationWriter | None = None,
    checkout: Path | None = None,
    repo_path: str = "",
    fixture_key: str = "",
    routing_key: str = "job.update",
    clock: Callable[[], datetime] | None = None,
) -> JobCheckpoint:
    """Классифицирует diff. cosmetic двигает sha и не переписывает разделы."""

    messages = build_triage_messages(files, tuple(sections))
    estimate = estimate_tokens(sum(len(item.content) for item in messages))
    diff_bytes = sum(len(item.diff.encode("utf-8")) for item in files)
    file_count = len(files)
    if estimate > TRIAGE_TOKEN_LIMIT:
        job.triage_class = "full_reanalysis"
        job.affected_sections = ()
        _classified(
            job,
            triage_class="full_reanalysis",
            section_count=0,
            diff_bytes=diff_bytes,
            file_count=file_count,
            tokens=0,
            token_estimate=estimate,
            forced=True,
        )
        return run_update(
            job,
            client,
            {
                "class": "full_reanalysis",
                "reason_ru": _FORCED_REASON,
                "affected_sections": [],
            },
            sections=sections,
            request=request,
            writer=writer,
            store=store,
            fixture_key=fixture_key,
            routing_key=routing_key,
            clock=clock,
            checkout=checkout,
            documents=documents,
            repo_path=repo_path,
        )
    if job.token_usage >= client.settings.init_token_budget:
        budget = TokenBudgetExceeded()
        _rejected(job, budget)
        return apply_failure(
            job,
            budget,
            max_attempts=client.settings.job_max_attempts,
            routing_key=routing_key,
        )
    try:
        result = client.complete(
            role="fast",
            messages=messages,
            schema_name="triage",
            schema=load_triage_schema(),
            fixture_key=fixture_key,
        )
    except LlmFailure as exc:
        _rejected(job, exc)
        return apply_failure(
            job,
            exc,
            max_attempts=client.settings.job_max_attempts,
            routing_key=routing_key,
        )
    job.token_usage += result.usage.total_tokens
    kind, slugs = _decision(result.content)
    job.triage_class = kind
    job.affected_sections = slugs
    _classified(
        job,
        triage_class=kind,
        section_count=len(slugs),
        diff_bytes=diff_bytes,
        file_count=file_count,
        tokens=result.usage.total_tokens,
        token_estimate=estimate,
        forced=False,
    )
    if kind == "cosmetic":
        return _advance(job, client, request, head, routing_key=routing_key)
    if kind in {"local", "structural"} and not slugs:
        schema_error = LlmSchema("Пустой список разделов")
        _rejected(job, schema_error)
        job.triage_class = ""
        job.affected_sections = ()
        return apply_failure(
            job,
            schema_error,
            max_attempts=client.settings.job_max_attempts,
            routing_key=routing_key,
        )
    return run_update(
        job,
        client,
        {"class": kind, "reason_ru": _reason(result.content), "affected_sections": list(slugs)},
        sections=sections,
        request=request,
        writer=writer,
        store=store,
        fixture_key=fixture_key,
        routing_key=routing_key,
        clock=clock,
        checkout=checkout,
        documents=documents,
        repo_path=repo_path,
    )


def _advance(
    job: JobCheckpoint,
    client: LlmClient,
    request: IntegrationRequest,
    head: DocumentedHead | None,
    *,
    routing_key: str,
) -> JobCheckpoint:
    if head is None:
        return job
    try:
        head.advance_documented_sha(request.service_id, request.commit_sha)
    except AnalyzerError as exc:
        _rejected(job, exc)
        return apply_failure(
            job,
            exc,
            max_attempts=client.settings.job_max_attempts,
            routing_key=routing_key,
        )
    except Exception:
        failure = AnalyzerError("UNHANDLED", "Не удалось записать sha документации")
        _rejected(job, failure)
        return apply_failure(
            job,
            failure,
            max_attempts=client.settings.job_max_attempts,
            routing_key=routing_key,
        )
    get_logger().info(
        "Sha документации обновлен",
        event_type="triage_sha_advanced",
        step="triage",
        job_id=job.job_id,
        service_id=request.service_id,
        schema="triage",
        triage_class="cosmetic",
        documented_sha=request.commit_sha,
    )
    return job


def _decision(content: Mapping[str, Any]) -> tuple[str, tuple[str, ...]]:
    kind = content.get("class")
    raw = content.get("affected_sections")
    if not isinstance(kind, str) or not isinstance(raw, list):
        return "", ()
    slugs = tuple(item for item in raw if isinstance(item, str) and item)
    return kind, slugs


def _reason(content: Mapping[str, Any]) -> str:
    value = content.get("reason_ru")
    if isinstance(value, str) and value:
        return value
    return "Класс обновления определен"


def _pack(files: Sequence[ChangedFile]) -> list[dict[str, str]]:
    chosen: list[dict[str, str]] = []
    for item in files:
        path = item.path.strip()
        status = item.status.strip()
        if path == "" or status == "":
            continue
        cleaned, _literals, _names = sanitize_text(item.diff)
        full = {"diff": cleaned, "path": path, "status": status}
        if _nbytes([*chosen, full]) <= DIFF_BYTE_LIMIT:
            chosen.append(full)
            continue
        fitted = _shrink(chosen, path, status, cleaned)
        if fitted is not None:
            chosen.append(fitted)
        break
    return chosen


def _shrink(
    chosen: Sequence[Mapping[str, str]],
    path: str,
    status: str,
    diff: str,
) -> dict[str, str] | None:
    best: dict[str, str] | None = None
    low = 0
    high = len(diff)
    while low <= high:
        mid = (low + high) // 2
        candidate = {"diff": diff[:mid], "path": path, "status": status}
        if _nbytes([*chosen, candidate]) <= DIFF_BYTE_LIMIT:
            best = candidate
            low = mid + 1
        else:
            high = mid - 1
    if best is None:
        return None
    return best


def _nbytes(items: Sequence[Mapping[str, str]]) -> int:
    payload = json.dumps(list(items), ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return len(payload.encode("utf-8"))


def _slugs(sections: Sequence[str]) -> list[str]:
    seen: set[str] = set()
    result: list[str] = []
    for item in sections:
        if not isinstance(item, str) or item == "" or item in seen:
            continue
        seen.add(item)
        result.append(item)
    return result


def _classified(
    job: JobCheckpoint,
    *,
    triage_class: str,
    section_count: int,
    diff_bytes: int,
    file_count: int,
    tokens: int,
    token_estimate: int,
    forced: bool,
) -> None:
    get_logger().info(
        "Изменения классифицированы",
        event_type="triage_classified",
        step="triage",
        job_id=job.job_id,
        service_id=job.service_id,
        schema="triage",
        triage_class=triage_class,
        section_count=section_count,
        diff_bytes=diff_bytes,
        file_count=file_count,
        tokens=tokens,
        token_estimate=token_estimate,
        forced=forced,
    )


def _rejected(job: JobCheckpoint, failure: AnalyzerError) -> None:
    get_logger().info(
        "Triage не принят",
        event_type="triage_rejected",
        step="triage",
        job_id=job.job_id,
        service_id=job.service_id,
        schema="triage",
        error_code=failure.code,
    )


def _system_prompt() -> str:
    return _fenced(_SYSTEM_PROMPT_PATH)


def _triage_prompt() -> str:
    return _TRIAGE_PROMPT_PATH.read_text(encoding="utf-8")


def _fenced(path: Path) -> str:
    raw = path.read_text(encoding="utf-8")
    marker = "```text\n"
    start = raw.index(marker) + len(marker)
    end = raw.index("\n```", start)
    return raw[start:end]
