"""Пайплайн обновления: structural повторяет integrations и minimal-edit."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from datetime import datetime
from pathlib import Path
from typing import Any

from daas_analyzer.domain.errors import (
    AnalyzerError,
    LlmFailure,
    LlmSchema,
    TokenBudgetExceeded,
    apply_failure,
)
from daas_analyzer.domain.models import JobCheckpoint
from daas_analyzer.llm.client import ChatMessage, LlmClient
from daas_analyzer.log import get_logger
from daas_analyzer.pipelines.steps.documentation import (
    DocumentationWriter,
    build_documentation_snapshot,
)
from daas_analyzer.pipelines.steps.integrations import (
    IntegrationRequest,
    IntegrationWriter,
    StepStore,
    run_integrations,
    sanitize_text,
)

MINIMAL_EDIT_SCHEMA: dict[str, Any] = {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "$id": "https://daas.local/schemas/minimal_edit.json",
    "title": "minimal_edit",
    "type": "object",
    "additionalProperties": False,
    "required": ["sections"],
    "properties": {
        "sections": {
            "type": "array",
            "items": {
                "type": "object",
                "additionalProperties": False,
                "required": ["slug", "title", "body_md", "source_refs"],
                "properties": {
                    "slug": {"type": "string", "pattern": "^[a-z0-9][a-z0-9-]{0,80}$"},
                    "title": {"type": "string"},
                    "body_md": {"type": "string", "minLength": 1, "maxLength": 20000},
                    "source_refs": {
                        "type": "array",
                        "items": {
                            "type": "object",
                            "additionalProperties": False,
                            "required": ["path", "start_line", "end_line"],
                            "properties": {
                                "path": {"type": "string", "minLength": 1},
                                "start_line": {"type": "integer", "minimum": 1},
                                "end_line": {"type": "integer", "minimum": 1},
                            },
                        },
                    },
                },
            },
        }
    },
}


def _slugs(triage: Mapping[str, Any]) -> list[str]:
    raw = triage.get("affected_sections", [])
    if not isinstance(raw, list):
        return []
    return [item for item in raw if isinstance(item, str) and item]


def _edit_prompt(slugs: list[str], sections: Mapping[str, str]) -> str:
    chunks = [f"## {slug}\n{sections.get(slug, '')}" for slug in slugs]
    cleaned, _literals, _names = sanitize_text("\n\n".join(chunks))
    return cleaned


def _selected(content: Mapping[str, Any], slugs: list[str]) -> dict[str, Any]:
    raw = content.get("sections")
    allowed = set(slugs)
    chosen: list[object] = []
    if isinstance(raw, list):
        for item in raw:
            if not isinstance(item, dict):
                continue
            slug = item.get("slug")
            if isinstance(slug, str) and slug in allowed:
                chosen.append(item)
    return {"sections": chosen}


def _minimal_edit(
    job: JobCheckpoint,
    client: LlmClient,
    slugs: list[str],
    sections: Mapping[str, str],
    *,
    fixture_key: str,
    routing_key: str,
    checkout: Path | None = None,
    documents: DocumentationWriter | None = None,
    service_id: str = "",
    commit_sha: str = "",
    repo_path: str = "",
) -> JobCheckpoint:
    try:
        result = client.complete(
            role="analysis",
            messages=(ChatMessage("user", _edit_prompt(slugs, sections)),),
            schema_name="minimal_edit",
            schema=MINIMAL_EDIT_SCHEMA,
            fixture_key=fixture_key,
        )
    except LlmFailure as exc:
        return apply_failure(
            job,
            exc,
            max_attempts=client.settings.job_max_attempts,
            routing_key=routing_key,
        )
    job.token_usage += result.usage.total_tokens
    if checkout is None:
        return job
    try:
        snapshot = build_documentation_snapshot(
            _selected(result.content, slugs),
            schema=MINIMAL_EDIT_SCHEMA,
            checkout=checkout,
            repo_path=repo_path,
            service_id=service_id,
            commit_sha=commit_sha,
            source="update",
            delete_missing=False,
            require_overview=False,
            limit_sections=False,
            replace_layout=False,
        )
        if documents is not None:
            documents.apply(snapshot)
    except AnalyzerError as exc:
        _reject_edit(job, exc)
        return apply_failure(
            job,
            exc,
            max_attempts=client.settings.job_max_attempts,
            routing_key=routing_key,
        )
    except Exception:
        failure = AnalyzerError("UNHANDLED", "Не удалось записать правку раздела")
        _reject_edit(job, failure)
        return apply_failure(
            job,
            failure,
            max_attempts=client.settings.job_max_attempts,
            routing_key=routing_key,
        )
    if documents is not None:
        get_logger().info(
            "Правка разделов записана",
            event_type="minimal_edit_saved",
            step="minimal_edit",
            job_id=job.job_id,
            service_id=service_id,
            section_count=len(snapshot.sections),
        )
    return job


def _reject_edit(job: JobCheckpoint, failure: AnalyzerError) -> None:
    get_logger().info(
        "Правка разделов не записана",
        event_type="minimal_edit_rejected",
        step="minimal_edit",
        job_id=job.job_id,
        service_id=job.service_id,
        error_code=failure.code,
    )


def run_update(
    job: JobCheckpoint,
    client: LlmClient,
    triage: Mapping[str, Any],
    *,
    sections: Mapping[str, str],
    request: IntegrationRequest,
    writer: IntegrationWriter | None = None,
    store: StepStore | None = None,
    fixture_key: str = "",
    routing_key: str = "job.update",
    clock: Callable[[], datetime] | None = None,
    checkout: Path | None = None,
    documents: DocumentationWriter | None = None,
    repo_path: str = "",
) -> JobCheckpoint:
    """structural вызывает integrations и minimal-edit перечисленных разделов."""

    kind = str(triage.get("class", ""))
    if kind not in {"local", "structural"}:
        return job
    slugs = _slugs(triage)
    if not slugs:
        return apply_failure(
            job,
            LlmSchema("Пустой список разделов"),
            max_attempts=client.settings.job_max_attempts,
            routing_key=routing_key,
        )
    if kind == "structural":
        job = run_integrations(
            job,
            client,
            request,
            writer=writer,
            store=store,
            fixture_key=fixture_key,
            routing_key=routing_key,
            clock=clock,
        )
        step = job.steps.get("integrations")
        if job.error_code is not None or step is None or step.status != "succeeded":
            return job
        if job.token_usage >= client.settings.init_token_budget:
            return apply_failure(
                job,
                TokenBudgetExceeded(),
                max_attempts=client.settings.job_max_attempts,
                routing_key=routing_key,
            )
    return _minimal_edit(
        job,
        client,
        slugs,
        sections,
        fixture_key=fixture_key,
        routing_key=routing_key,
        checkout=checkout,
        documents=documents,
        service_id=request.service_id,
        commit_sha=request.commit_sha,
        repo_path=repo_path,
    )
