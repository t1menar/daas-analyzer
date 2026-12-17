"""План статуса и outbox после раннего ack. Репозиторий только записывает."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from daas_analyzer.domain.errors import AnalyzerError, FailureOutcome, settle_failure
from daas_analyzer.domain.models import JobClaim, OutboxInsert

STEP_CODES = frozenset({"project_map", "modules", "api", "integrations", "documentation", "chunks"})
ACTIVE = frozenset({"running", "waiting_llm"})


class PlannedFailure:
    """Исход ошибки и две строки outbox: брокер и SSE."""

    def __init__(self, outcome: FailureOutcome, records: tuple[OutboxInsert, OutboxInsert]) -> None:
        self.outcome = outcome
        self.records = records


def plan_claim(status: str, attempt: int) -> JobClaim:
    """queued становится running. cancelled, succeeded и failed только подтверждаются."""

    if status == "cancelled":
        return JobClaim(status="cancelled", attempt=attempt, run=False, ack=True)
    if status in {"succeeded", "failed"}:
        return JobClaim(status=status, attempt=attempt, run=False, ack=True)
    if status == "queued":
        return JobClaim(status="running", attempt=attempt, run=True, ack=True)
    if status in ACTIVE:
        return JobClaim(status=status, attempt=attempt, run=True, ack=True)
    return JobClaim(status=status, attempt=attempt, run=False, ack=False)


def plan_failure(
    *,
    status: str,
    attempt: int,
    error: AnalyzerError,
    max_attempts: int,
    routing_key: str,
    job_id: str,
    service_id: str,
    tenant_id: str,
    kind: str,
    payload: Mapping[str, Any],
) -> PlannedFailure | None:
    """None, если статус уже не running и не waiting_llm. cancelled не перезаписывается."""

    if status not in ACTIVE:
        return None
    outcome = settle_failure(
        error,
        attempt,
        max_attempts=max_attempts,
        routing_key=routing_key,
    )
    broker = _broker_record(
        outcome=outcome,
        error=error,
        routing_key=routing_key,
        payload=payload,
        job_id=job_id,
        service_id=service_id,
        tenant_id=tenant_id,
    )
    sse = _sse_record(
        outcome=outcome,
        job_id=job_id,
        service_id=service_id,
        tenant_id=tenant_id,
        kind=kind,
    )
    return PlannedFailure(outcome, (broker, sse))


def started_record(
    *,
    job_id: str,
    service_id: str,
    tenant_id: str,
    kind: str,
) -> OutboxInsert:
    return _sse(
        event="job.started",
        payload={"job_id": job_id, "kind": kind},
        job_id=job_id,
        service_id=service_id,
        tenant_id=tenant_id,
    )


def waiting_record(
    *,
    job_id: str,
    service_id: str,
    tenant_id: str,
    step_code: str,
) -> OutboxInsert:
    return _sse(
        event="job.waiting_llm",
        payload={"job_id": job_id, "step_code": step_code},
        job_id=job_id,
        service_id=service_id,
        tenant_id=tenant_id,
    )


def _command(payload: Mapping[str, Any], attempt: int | None = None) -> dict[str, Any]:
    value = payload["attempt"] if attempt is None else attempt
    return {
        "job_id": payload["job_id"],
        "service_id": payload["service_id"],
        "tenant_id": payload["tenant_id"],
        "kind": payload["kind"],
        "attempt": value,
        "trace_id": payload["trace_id"],
    }


def _broker_record(
    *,
    outcome: FailureOutcome,
    error: AnalyzerError,
    routing_key: str,
    payload: Mapping[str, Any],
    job_id: str,
    service_id: str,
    tenant_id: str,
) -> OutboxInsert:
    if outcome.exchange == "daas.retry":
        body = _command(payload, outcome.attempt)
        expiration = outcome.expiration_ms
    else:
        body = {
            "origin_routing_key": routing_key,
            "attempt": outcome.attempt,
            "error_message": error.message,
            "message": _command(payload),
        }
        expiration = None
    return OutboxInsert(
        exchange=outcome.exchange,
        routing_key=outcome.routing_key,
        sse_event=None,
        expiration_ms=expiration,
        payload=body,
        state="pending",
        aggregate_type="job",
        aggregate_id=job_id,
        tenant_id=tenant_id,
        service_id=service_id,
    )


def _sse_record(
    *,
    outcome: FailureOutcome,
    job_id: str,
    service_id: str,
    tenant_id: str,
    kind: str,
) -> OutboxInsert:
    if outcome.sse_event == "job.failed":
        body: dict[str, Any] = {
            "job_id": job_id,
            "kind": kind,
            "error_code": outcome.error_code,
        }
    else:
        body = {"job_id": job_id, "kind": kind}
    return _sse(
        event=outcome.sse_event,
        payload=body,
        job_id=job_id,
        service_id=service_id,
        tenant_id=tenant_id,
    )


def _sse(
    *,
    event: str,
    payload: dict[str, Any],
    job_id: str,
    service_id: str,
    tenant_id: str,
) -> OutboxInsert:
    return OutboxInsert(
        exchange=None,
        routing_key=None,
        sse_event=event,
        expiration_ms=None,
        payload=payload,
        state="published",
        aggregate_type="job",
        aggregate_id=job_id,
        tenant_id=tenant_id,
        service_id=service_id,
    )
