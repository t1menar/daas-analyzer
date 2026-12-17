"""Разбор команды job.init. Лишние поля и секреты в текст ошибки не попадают."""

from __future__ import annotations

import json
import re
from typing import cast

from daas_analyzer.domain.models import InitMessage

_UUID = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$")
_FIELDS = frozenset({"job_id", "service_id", "tenant_id", "kind", "attempt", "trace_id"})


class InvalidInitMessage(ValueError):
    """Тело не является InitJob. В текст не копируется payload."""

    def __init__(self) -> None:
        super().__init__("Сообщение init не разобрано")


def parse_init_message(body: bytes) -> InitMessage:
    """Проверяет JSON команды job.init. additionalProperties запрещены."""

    try:
        parsed = json.loads(body.decode("utf-8"))
    except (UnicodeError, json.JSONDecodeError):
        raise InvalidInitMessage() from None
    if not isinstance(parsed, dict) or set(parsed) != _FIELDS:
        raise InvalidInitMessage()
    job_id = _uuid(parsed.get("job_id"))
    service_id = _uuid(parsed.get("service_id"))
    tenant_id = _uuid(parsed.get("tenant_id"))
    kind = parsed.get("kind")
    attempt = parsed.get("attempt")
    trace_id = parsed.get("trace_id")
    if kind != "init" or not _attempt(attempt) or not _trace(trace_id):
        raise InvalidInitMessage()
    if job_id is None or service_id is None or tenant_id is None:
        raise InvalidInitMessage()
    return InitMessage(
        job_id=job_id,
        service_id=service_id,
        tenant_id=tenant_id,
        kind="init",
        attempt=cast(int, attempt),
        trace_id=cast(str, trace_id),
    )


def _uuid(value: object) -> str | None:
    if not isinstance(value, str) or _UUID.fullmatch(value) is None:
        return None
    return value


def _attempt(value: object) -> bool:
    return type(value) is int and 1 <= value <= 5


def _trace(value: object) -> bool:
    if not isinstance(value, str) or value == "" or len(value) > 200:
        return False
    return "\x00" not in value
