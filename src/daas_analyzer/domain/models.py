"""Доменные модели документов, шагов и журнала LLM."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from typing import Any


@dataclass(frozen=True)
class LlmCall:
    """Один HTTP-вызов роли. В журнал попадает и неуспешный."""

    role: str
    model: str
    schema_name: str
    http_status: int | None
    attempt: int


@dataclass
class StepCheckpoint:
    """Чекпоинт шага. succeeded с тем же input_hash модель не вызывает."""

    step_code: str
    status: str
    output: dict[str, Any]
    token_usage: int
    calls: tuple[LlmCall, ...]
    input_hash: str | None = None
    error_code: str | None = None
    error_message: str | None = None
    started_at: datetime | None = None
    finished_at: datetime | None = None


@dataclass(frozen=True)
class StackComponent:
    """Технология паспорта. Пустая version значит, что манифест не назвал версию."""

    name: str
    version: str


@dataclass(frozen=True)
class ApiContractRecord:
    """Разобранный контракт для api_contract. spec это JSON-проекция, не текст ответа LLM."""

    kind: str
    name: str
    spec: dict[str, Any]


@dataclass(frozen=True)
class ApiOperationRecord:
    """Операция для api_operation. kind здесь openapi, proto или asyncapi."""

    kind: str
    method: str
    path_or_name: str
    summary: str
    code_path: str | None
    code_start: int | None
    code_end: int | None
    contract_kind: str | None
    contract_name: str | None


@dataclass(frozen=True)
class ServiceGitState:
    """Итог подготовки git. Секрета и URL с userinfo здесь нет."""

    target_branch: str
    target_branch_source: str
    archived: bool
    archived_known: bool
    last_commit_at: datetime | None
    commit_sha: str
    staleness: str
    staleness_reason: str | None


@dataclass
class JobCheckpoint:
    """Состояние job в памяти воркера. Секретов не хранит."""

    attempt: int = 1
    status: str = "running"
    error_code: str | None = None
    token_usage: int = 0
    steps: dict[str, StepCheckpoint] = field(default_factory=dict)
    exchange: str = ""
    routing_key: str = ""
    sse_event: str = ""
    job_id: str = ""
    service_id: str = ""
