"""Шаг project_map: схема project_map и роль ANALYSIS."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any

from daas_analyzer.domain.models import JobCheckpoint
from daas_analyzer.llm.client import ChatMessage, LlmClient
from daas_analyzer.llm.step import execute_step


def run_project_map(
    job: JobCheckpoint,
    client: LlmClient,
    messages: Sequence[ChatMessage],
    schema: Mapping[str, Any],
    *,
    fixture_key: str = "",
    schema_name: str = "project_map",
    routing_key: str = "job.init",
) -> JobCheckpoint:
    """Один шаг карты проекта. Предыдущие succeeded шаги не переписывает."""

    return execute_step(
        job,
        client,
        step_code="project_map",
        role="analysis",
        messages=messages,
        schema=schema,
        schema_name=schema_name,
        fixture_key=fixture_key,
        routing_key=routing_key,
    )
