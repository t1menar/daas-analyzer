"""Доменные модели документов, шагов и журнала LLM."""

from __future__ import annotations

from dataclasses import dataclass, field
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
    """Чекпоинт шага. succeeded не стирается следующим сбоем."""

    step_code: str
    status: str
    output: dict[str, Any]
    token_usage: int
    calls: tuple[LlmCall, ...]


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
