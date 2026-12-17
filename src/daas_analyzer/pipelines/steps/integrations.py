"""Шаг integrations: отпечатки, связи и key_env без значений."""

from __future__ import annotations

import json
import re
from collections.abc import Callable, Mapping
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Protocol
from urllib.parse import urlsplit

from daas_analyzer.domain.errors import AnalyzerError, apply_failure
from daas_analyzer.domain.models import (
    IntegrationSnapshot,
    JobCheckpoint,
    StepCheckpoint,
    StoredBroker,
    StoredDatabase,
    StoredFingerprint,
    StoredIntegration,
    StoredKeyEnv,
)
from daas_analyzer.llm.client import ChatMessage, LlmClient
from daas_analyzer.llm.step import canonical_input_hash, checkpoint_reusable, execute_step
from daas_analyzer.log import get_logger

FIXED_SECRET = "секрет, значение не сохраняется"
_SECRET_MARKERS = ("PASSWORD", "SECRET", "TOKEN", "KEY")
_FINGERPRINT_KIND = {
    "http": "http_host",
    "grpc": "grpc_service",
    "broker": "topic",
    "db": "db",
}
_ALIAS = re.compile(r"^[a-z0-9][a-z0-9._-]{0,62}$")
_ENV_NAME = re.compile(r"^[A-Z][A-Z0-9_]{0,63}$")
_ASSIGN = re.compile(r"\b([A-Z][A-Z0-9_]{0,63})\s*=\s*(\"[^\"]*\"|'[^']*'|\S+)")
_URL = re.compile(r"\b[A-Za-z][A-Za-z0-9+.-]*://[^\s'\"<>]+")
_AUTH = re.compile(r"(?i)authorization\s*[:=]\s*\S+(?:\s+\S+)?")
_BEARER = re.compile(r"(?i)\bBearer\s+(\S+)")
_SCHEMA_CACHE: dict[str, Any] | None = None


class IntegrationWriter(Protocol):
    """Запись снимка. Реализация держит транзакцию."""

    def apply(self, snapshot: IntegrationSnapshot) -> None: ...


class StepStore(Protocol):
    """Чтение и запись чекпоинта job_step."""

    def load(self, job_id: str) -> Mapping[str, StepCheckpoint]: ...

    def save(self, job_id: str, service_id: str, step: StepCheckpoint) -> None: ...


class IntegrationRequest:
    """Вход шага. Секреты в текстах вычищаются до вызова модели."""

    def __init__(
        self,
        *,
        tenant_id: str,
        service_id: str,
        service_name: str,
        commit_sha: str,
        api_text: str = "",
        calls_text: str = "",
        env_text: str = "",
        sql_text: str = "",
        known_services: tuple[str, ...] = (),
    ) -> None:
        self.tenant_id = tenant_id
        self.service_id = service_id
        self.service_name = service_name
        self.commit_sha = commit_sha
        self.api_text = api_text
        self.calls_text = calls_text
        self.env_text = env_text
        self.sql_text = sql_text
        self.known_services = known_services


def load_integrations_schema() -> dict[str, Any]:
    """Схема Draft 2020-12 из файла, сверенного со спекой."""

    global _SCHEMA_CACHE
    if _SCHEMA_CACHE is None:
        raw = Path(__file__).with_name("integrations.schema.json").read_text(encoding="utf-8")
        parsed = json.loads(raw)
        if not isinstance(parsed, dict):
            raise ValueError("Схема integrations не объект")
        _SCHEMA_CACHE = parsed
    return _SCHEMA_CACHE


def is_secret_name(name: str) -> bool:
    """Имя с префиксом или суффиксом PASSWORD, SECRET, TOKEN или KEY."""

    upper = name.upper()
    return any(
        upper == marker or upper.startswith(f"{marker}_") or upper.endswith(f"_{marker}")
        for marker in _SECRET_MARKERS
    )


def _unquote(value: str) -> str:
    if len(value) >= 2 and value[0] == value[-1] and value[0] in {'"', "'"}:
        return value[1:-1]
    return value


def _remember_url(url: str, literals: set[str]) -> None:
    trimmed = url.rstrip(".,);")
    if trimmed:
        literals.add(trimmed)
    parsed = urlsplit(trimmed)
    if parsed.password:
        literals.add(parsed.password)


def _url_phrase(url: str) -> str:
    parsed = urlsplit(url.rstrip(".,);"))
    scheme = parsed.scheme.lower()
    engine = "postgresql" if scheme in {"postgres", "postgresql"} else scheme
    name = parsed.path.lstrip("/").split("/")[0]
    if name:
        return f"движок {engine}, база {name}"
    return f"движок {engine}"


def _scrub(text: str, literals: set[str] | frozenset[str]) -> str:
    cleaned = text
    for literal in sorted((item for item in literals if len(item) >= 3), key=len, reverse=True):
        cleaned = cleaned.replace(literal, "")
    return cleaned


def sanitize_text(text: str) -> tuple[str, frozenset[str], frozenset[str]]:
    """Убирает значения после =, строки подключения и Authorization."""

    literals: set[str] = set()
    names: set[str] = set()

    def assign(match: re.Match[str]) -> str:
        name = match.group(1)
        value = _unquote(match.group(2))
        if "://" in value or is_secret_name(name):
            names.add(name)
            if value:
                literals.add(value)
            if "://" in value:
                _remember_url(value, literals)
        return name

    def hide_url(match: re.Match[str]) -> str:
        _remember_url(match.group(0), literals)
        return _url_phrase(match.group(0))

    def hide_auth(match: re.Match[str]) -> str:
        chunk = match.group(0)
        literals.add(chunk)
        for bearer in _BEARER.finditer(chunk):
            literals.add(bearer.group(1))
        return ""

    def hide_bearer(match: re.Match[str]) -> str:
        literals.add(match.group(1))
        return ""

    cleaned = _ASSIGN.sub(assign, text)
    cleaned = _URL.sub(hide_url, cleaned)
    cleaned = _AUTH.sub(hide_auth, cleaned)
    cleaned = _BEARER.sub(hide_bearer, cleaned)
    return _scrub(cleaned, literals), frozenset(literals), frozenset(names)


def _instructions() -> str:
    root = Path(__file__).resolve().parents[2]
    parts = [
        (root / "prompts" / "integrations.md").read_text(encoding="utf-8"),
        (root / "skills" / "no-secrets.md").read_text(encoding="utf-8"),
        (root / "skills" / "confidence.md").read_text(encoding="utf-8"),
    ]
    return "\n\n".join(parts)


def _messages(
    request: IntegrationRequest,
) -> tuple[tuple[ChatMessage, ...], frozenset[str], frozenset[str]]:
    raw = "\n\n".join(
        (
            _instructions(),
            "api:",
            request.api_text,
            "calls:",
            request.calls_text,
            "env:",
            request.env_text,
            "sql:",
            request.sql_text,
            "known_services:",
            "\n".join(request.known_services),
        )
    )
    cleaned, literals, names = sanitize_text(raw)
    return (ChatMessage("user", cleaned),), literals, names


def _text(value: object, literals: frozenset[str]) -> str:
    if not isinstance(value, str):
        return ""
    return _scrub(value, literals).strip()


def _http_hostport(value: str) -> str:
    if "://" in value:
        parsed = urlsplit(value)
        host = parsed.hostname or ""
        if parsed.port:
            return f"{host}:{parsed.port}"
        return host
    base = value.split("/")[0]
    if "@" in base:
        base = base.rsplit("@", 1)[1]
    return base


def _database_name(value: str) -> str:
    if "://" in value:
        return urlsplit(value).path.lstrip("/").split("/")[0]
    return value.split("/")[0].split("?")[0]


def _fingerprint(kind: str, value: str) -> str:
    if kind == "http":
        return _http_hostport(value)
    if kind == "db":
        return _database_name(value)
    return value


def _alias(kind: str, raw: object, fingerprint: str, literals: frozenset[str]) -> str:
    if not isinstance(raw, str):
        return ""
    cleaned = _scrub(raw, literals).strip()
    if _ALIAS.fullmatch(cleaned) is None:
        return ""
    if kind == "grpc" and ("." in cleaned or cleaned == fingerprint):
        return ""
    return cleaned


def _lines(start: object, end: object) -> tuple[int | None, int | None]:
    if type(start) is int and type(end) is int and start >= 1 and end >= start:
        return start, end
    return None, None


def _contract(kind: object, ref: object, literals: frozenset[str]) -> tuple[str | None, str | None]:
    if isinstance(kind, str) and kind and isinstance(ref, str) and ref:
        return kind, _text(ref, literals)
    return None, None


def build_snapshot(
    content: Mapping[str, Any],
    request: IntegrationRequest,
    *,
    literals: frozenset[str],
    secret_names: frozenset[str],
) -> IntegrationSnapshot:
    """Собирает снимок: direction, отпечаток, alias и описания без значений."""

    databases = tuple(
        StoredDatabase(
            engine=_text(item.get("engine"), literals),
            name=_text(item.get("name"), literals),
            description_ru=_text(item.get("description_ru"), literals),
        )
        for item in content["databases"]
        if _text(item.get("name"), literals)
    )
    names = {item.name for item in databases}
    integrations: list[StoredIntegration] = []
    for item in content["integrations"]:
        kind = str(item["kind"])
        fingerprint = _text(_fingerprint(kind, _text(item.get("fingerprint"), literals)), literals)
        endpoint = _text(item.get("endpoint"), literals)
        if kind == "db" and "://" in str(item.get("endpoint", "")):
            endpoint = _database_name(str(item.get("endpoint")))
            endpoint = _text(endpoint, literals)
        database_name = None
        if kind == "db":
            if fingerprint in names:
                database_name = fingerprint
            elif endpoint in names:
                database_name = endpoint
        code_start, code_end = _lines(item.get("code_start"), item.get("code_end"))
        contract_kind, contract_ref = _contract(
            item.get("contract_kind"), item.get("contract_ref"), literals
        )
        protocol = item.get("broker_protocol") if kind == "broker" else None
        if protocol not in {"kafka", "rabbitmq", "other"}:
            protocol = None
        api_style = item.get("api_style") if kind == "http" else None
        if api_style not in {"graphql", "websocket"}:
            api_style = None
        integrations.append(
            StoredIntegration(
                kind=kind,
                sync_mode=str(item["sync_mode"]),
                method=_text(item.get("method"), literals),
                endpoint=endpoint,
                description_ru=_text(item.get("description_ru"), literals),
                fingerprint=fingerprint,
                target_alias=_alias(kind, item.get("target_alias"), fingerprint, literals),
                confidence=str(item["confidence_hint"]),
                direction="in" if kind == "broker" and item.get("role") == "consumer" else "out",
                broker_protocol=None if protocol is None else str(protocol),
                api_style=None if api_style is None else str(api_style),
                code_path=_text(item.get("code_path"), literals) or None,
                code_start=code_start,
                code_end=code_end,
                contract_kind=contract_kind,
                contract_ref=contract_ref,
                database_name=database_name,
            )
        )
    brokers = tuple(
        StoredBroker(
            kind=str(item["kind"]),
            name=_text(item.get("name"), literals),
            description_ru=_text(item.get("description_ru"), literals),
        )
        for item in content["brokers"]
        if _text(item.get("name"), literals)
    )
    found: dict[tuple[str, str], None] = {}
    for item in content["fingerprints"]:
        value = _text(item.get("value"), literals)
        kind = str(item.get("kind", ""))
        if value and kind:
            found[(kind, value)] = None
    for row in integrations:
        if row.fingerprint:
            found[(_FINGERPRINT_KIND[row.kind], row.fingerprint)] = None
    key_env: list[StoredKeyEnv] = []
    for item in content["key_env"]:
        name = item.get("name")
        if not isinstance(name, str) or _ENV_NAME.fullmatch(name) is None:
            continue
        if is_secret_name(name) or name in secret_names:
            description = FIXED_SECRET
        else:
            description = _text(item.get("description_ru"), literals)
        key_env.append(StoredKeyEnv(name=name, description_ru=description))
    return IntegrationSnapshot(
        tenant_id=request.tenant_id,
        service_id=request.service_id,
        service_label=request.service_name,
        commit_sha=request.commit_sha,
        integrations=tuple(integrations),
        databases=databases,
        brokers=brokers,
        fingerprints=tuple(StoredFingerprint(kind, value) for kind, value in found),
        key_env=tuple(key_env),
    )


def _moment(clock: Callable[[], datetime] | None) -> datetime:
    moment = datetime.now(UTC) if clock is None else clock()
    if moment.tzinfo is None:
        raise ValueError("Часы чекпоинта должны быть с временной зоной")
    return moment


def _remember_failure(
    job: JobCheckpoint,
    step: StepCheckpoint,
    exc: Exception,
    *,
    store: StepStore | None,
    started: datetime,
    clock: Callable[[], datetime] | None,
    routing_key: str,
    attempts: int,
) -> JobCheckpoint:
    if isinstance(exc, AnalyzerError):
        failure: AnalyzerError = exc
    else:
        failure = AnalyzerError("UNHANDLED", "Не удалось записать интеграции")
    step.status = "failed"
    step.error_code = failure.code
    step.error_message = failure.message
    step.started_at = started
    step.finished_at = _moment(clock)
    if store is not None:
        store.save(job.job_id, job.service_id, step)
    return apply_failure(job, failure, max_attempts=attempts, routing_key=routing_key)


def run_integrations(
    job: JobCheckpoint,
    client: LlmClient,
    request: IntegrationRequest,
    *,
    writer: IntegrationWriter | None = None,
    store: StepStore | None = None,
    fixture_key: str = "",
    routing_key: str = "job.init",
    clock: Callable[[], datetime] | None = None,
) -> JobCheckpoint:
    """Вызывает схему integrations и пишет паспорт, если чекпоинт не совпал."""

    if store is not None:
        if job.job_id == "" or job.service_id == "":
            raise ValueError("У job нет идентификатора для чекпоинта")
        for code, saved in store.load(job.job_id).items():
            job.steps[code] = saved
    schema = load_integrations_schema()
    messages, literals, secret_names = _messages(request)
    digest = canonical_input_hash(
        commit_sha=request.commit_sha,
        schema_name="integrations",
        messages=messages,
    )
    settings = client.settings
    reusable = checkpoint_reusable(job.steps.get("integrations"), digest)
    if reusable or job.token_usage >= settings.init_token_budget:
        return execute_step(
            job,
            client,
            step_code="integrations",
            role="analysis",
            messages=messages,
            schema=schema,
            schema_name="integrations",
            fixture_key=fixture_key,
            routing_key=routing_key,
            input_hash=digest,
        )
    started = _moment(clock)
    if store is not None:
        store.save(
            job.job_id,
            job.service_id,
            StepCheckpoint(
                step_code="integrations",
                status="running",
                output={},
                token_usage=0,
                calls=(),
                input_hash=digest,
                started_at=started,
            ),
        )
    result = execute_step(
        job,
        client,
        step_code="integrations",
        role="analysis",
        messages=messages,
        schema=schema,
        schema_name="integrations",
        fixture_key=fixture_key,
        routing_key=routing_key,
        input_hash=digest,
    )
    step = result.steps.get("integrations")
    if step is not None and step.status == "succeeded" and writer is not None:
        try:
            content = step.output.get("content", {})
            if not isinstance(content, dict):
                raise AnalyzerError("LLM_SCHEMA", "Ответ integrations не объект")
            snapshot = build_snapshot(
                content,
                request,
                literals=literals,
                secret_names=secret_names,
            )
            writer.apply(snapshot)
        except Exception as exc:
            return _remember_failure(
                result,
                step,
                exc,
                store=store,
                started=started,
                clock=clock,
                routing_key=routing_key,
                attempts=settings.job_max_attempts,
            )
        get_logger().info(
            "Интеграции записаны",
            event_type="integrations_saved",
            step="integrations",
            job_id=job.job_id,
            service_id=request.service_id,
            tenant_id=request.tenant_id,
            integration_count=len(snapshot.integrations),
            fingerprint_count=len(snapshot.fingerprints),
            database_count=len(snapshot.databases),
            key_env_count=len(snapshot.key_env),
        )
    if step is not None:
        step.started_at = started
        step.finished_at = _moment(clock)
        if store is not None:
            store.save(job.job_id, job.service_id, step)
    return result
