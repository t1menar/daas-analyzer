"""OpenAI-совместимый клиент chat completions и embeddings.

Чат: один вызов и ещё DAAS_LLM_MAX_RETRIES повторов на роль, затем FALLBACK.
Эмбеддинг: DAAS_LLM_MAX_RETRIES попыток и код EMBEDDING_FAILED, модели fallback нет.
401 и 403 останавливают роль сразу.
"""

from __future__ import annotations

import json
import random
import threading
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

import httpx
from jsonschema import Draft202012Validator

from daas_analyzer.config import Settings, normalize_secret
from daas_analyzer.domain.errors import (
    EmbeddingDimMismatch,
    EmbeddingFailed,
    LlmAuth,
    LlmSchema,
    LlmTransport,
)
from daas_analyzer.domain.models import LlmCall
from daas_analyzer.llm.embed import deterministic_dense
from daas_analyzer.log import get_logger

ROLE_HEADER = {
    "analysis": "ANALYSIS",
    "fast": "FAST",
    "embedding": "EMBEDDING",
    "fallback": "FALLBACK",
}
_RETRYABLE_STATUS = frozenset({408, 429, 500, 502, 503, 504})
_AUTH_STATUS = frozenset({401, 403})
_MOCK_TIMEOUT_SEC = 5.0
_JITTER_SEC = 0.25
_ERROR_TEXT_LIMIT = 300


@dataclass(frozen=True)
class ChatMessage:
    """Одно сообщение chat completions. В лог текст не пишется."""

    role: str
    content: str


@dataclass(frozen=True)
class TokenUsage:
    """Токены вызова. estimated значит, что провайдер не прислал usage."""

    total_tokens: int
    estimated: bool


@dataclass(frozen=True)
class ChatResult:
    """Успешный ответ роли, которая прошла схему."""

    content: dict[str, Any]
    model: str
    role: str
    usage: TokenUsage
    calls: tuple[LlmCall, ...]


@dataclass
class LlmMetrics:
    """Счетчики процесса. Это не ответ 429 наружу."""

    requests: int = 0
    retries: int = 0
    fallbacks: int = 0
    auth_failures: int = 0
    schema_failures: int = 0
    transport_failures: int = 0
    timeouts: int = 0
    concurrency_waits: int = 0
    by_role: dict[str, int] = field(default_factory=dict)
    by_status: dict[str, int] = field(default_factory=dict)


@dataclass(frozen=True)
class _Outcome:
    status: int | None
    body: dict[str, Any] | None
    problem: str | None


def estimate_tokens(char_count: int) -> int:
    """ceil(символы / 4) для промпта и ответа без usage."""

    if char_count <= 0:
        return 0
    return (char_count + 3) // 4


class LlmClient:
    """HTTP-клиент ролей ANALYSIS, FAST, EMBEDDING и FALLBACK."""

    def __init__(
        self,
        settings: Settings,
        *,
        transport: httpx.BaseTransport | None = None,
        sleep: Callable[[float], None] | None = None,
        clock: Callable[[], float] | None = None,
        rng: Callable[[], float] | None = None,
    ) -> None:
        self.settings = settings
        self.metrics = LlmMetrics()
        self._sleep = sleep or time.sleep
        self._clock = clock or time.monotonic
        self._rng = rng or random.random
        self._metrics_lock = threading.Lock()
        self._rpm_lock = threading.Lock()
        self._starts: list[float] = []
        slots = settings.llm_max_concurrency if settings.llm_max_concurrency > 0 else 1
        self._slots = threading.BoundedSemaphore(slots)
        self._bridge_wait: Callable[[str], None] | None = None
        self._bridge_resume: Callable[[], None] | None = None
        self._http = httpx.Client(
            base_url=settings.llm_base_url,
            transport=transport,
            timeout=httpx.Timeout(self._timeout_sec("analysis")),
        )

    def close(self) -> None:
        self._http.close()

    def set_bridge_wait(
        self,
        on_wait: Callable[[str], None] | None,
        on_resume: Callable[[], None] | None,
    ) -> None:
        """Хук вокруг chat в режиме bridge. В mock и real не вызывается."""

        self._bridge_wait = on_wait
        self._bridge_resume = on_resume

    def complete(
        self,
        *,
        role: str,
        messages: Sequence[ChatMessage],
        schema_name: str,
        schema: Mapping[str, Any],
        fixture_key: str = "",
    ) -> ChatResult:
        """Зовет роль, затем один раз FALLBACK. В bridge сначала пишет waiting_llm."""

        self._note_bridge_wait(schema_name)
        try:
            return self._complete_inner(
                role=role,
                messages=messages,
                schema_name=schema_name,
                schema=schema,
                fixture_key=fixture_key,
            )
        finally:
            self._note_bridge_resume()

    def _note_bridge_wait(self, schema_name: str) -> None:
        if self.settings.llm_provider == "bridge" and self._bridge_wait is not None:
            self._bridge_wait(schema_name)

    def _note_bridge_resume(self) -> None:
        if self.settings.llm_provider == "bridge" and self._bridge_resume is not None:
            self._bridge_resume()

    def _complete_inner(
        self,
        *,
        role: str,
        messages: Sequence[ChatMessage],
        schema_name: str,
        schema: Mapping[str, Any],
        fixture_key: str = "",
    ) -> ChatResult:
        if role not in {"analysis", "fast", "fallback"}:
            raise LlmTransport("Неизвестная роль модели")
        roles = ("fallback",) if role == "fallback" else (role, "fallback")
        calls: list[LlmCall] = []
        last_kind = "transport"
        limit = 1 + max(0, self.settings.llm_max_retries)
        original = list(messages)
        for index, current in enumerate(roles):
            if index > 0:
                self._add_metric("fallbacks")
                self._emit(
                    "info",
                    "Смена модели на fallback",
                    event_type="llm_fallback",
                    role=ROLE_HEADER[current],
                    model=self._model(current),
                    schema=schema_name,
                    attempt=0,
                    http_status=None,
                    latency_ms=0,
                )
            current_messages = list(original)
            schema_error: str | None = None
            for attempt in range(1, limit + 1):
                payload = {
                    "model": self._model(current),
                    "messages": [
                        {"role": item.role, "content": item.content} for item in current_messages
                    ],
                    "response_format": {
                        "type": "json_schema",
                        "json_schema": {
                            "name": schema_name,
                            "strict": True,
                            "schema": dict(schema),
                        },
                    },
                }
                outcome = self._post(
                    "/chat/completions", payload, current, fixture_key, schema_name
                )
                calls.append(
                    LlmCall(
                        role=ROLE_HEADER[current],
                        model=self._model(current),
                        schema_name=schema_name,
                        http_status=outcome.status,
                        attempt=attempt,
                    )
                )
                if outcome.problem in {"timeout", "connect"} or outcome.status in _RETRYABLE_STATUS:
                    last_kind = "transport"
                    schema_error = None
                elif outcome.status in _AUTH_STATUS:
                    self._add_metric("auth_failures")
                    self._emit(
                        "error",
                        "Провайдер отклонил ключ модели",
                        event_type="llm_auth",
                        role=ROLE_HEADER[current],
                        model=self._model(current),
                        schema=schema_name,
                        attempt=attempt,
                        http_status=outcome.status,
                        latency_ms=0,
                    )
                    raise LlmAuth(calls=calls)
                elif outcome.status not in {200, 422}:
                    self._add_metric("transport_failures")
                    raise LlmTransport(calls=calls)
                else:
                    parsed, schema_error = self._validated(outcome, schema)
                    raw = _content_text(outcome.body)
                    if schema_error is None and parsed is not None and raw is not None:
                        usage = _usage(outcome.body, current_messages, raw)
                        self._emit(
                            "info",
                            "Вызов модели",
                            event_type="llm_call",
                            role=ROLE_HEADER[current],
                            model=self._model(current),
                            schema=schema_name,
                            attempt=attempt,
                            http_status=outcome.status,
                            latency_ms=0,
                        )
                        return ChatResult(
                            content=parsed,
                            model=self._model(current),
                            role=ROLE_HEADER[current],
                            usage=usage,
                            calls=tuple(calls),
                        )
                    last_kind = "schema"
                    self._add_metric("schema_failures")
                if attempt == limit:
                    break
                self._add_metric("retries")
                self._sleep(self._delay(attempt))
                if schema_error is not None:
                    current_messages = _with_validation_error(original, schema_error)
        if last_kind == "schema":
            raise LlmSchema(calls=calls)
        raise LlmTransport(calls=calls)

    def embed(self, text: str, *, fixture_key: str = "") -> tuple[float, ...]:
        """Локальный det_v1 либо HTTP embeddings. Fallback-модели нет."""

        if self._local_embeddings():
            return deterministic_dense(text)
        limit = max(1, self.settings.llm_max_retries)
        calls: list[LlmCall] = []
        model = self._model("embedding")
        for attempt in range(1, limit + 1):
            if attempt > 1:
                self._add_metric("retries")
                self._sleep(self._delay(attempt - 1))
            outcome = self._post(
                "/embeddings",
                {"model": model, "input": text},
                "embedding",
                fixture_key,
                "",
            )
            calls.append(
                LlmCall(
                    role="EMBEDDING",
                    model=model,
                    schema_name="",
                    http_status=outcome.status,
                    attempt=attempt,
                )
            )
            if outcome.status in _AUTH_STATUS:
                self._add_metric("auth_failures")
                raise LlmAuth(calls=calls)
            if outcome.problem in {"timeout", "connect"} or outcome.status in _RETRYABLE_STATUS:
                continue
            if outcome.status != 200:
                raise EmbeddingFailed(calls=calls)
            vector = _vector(outcome.body)
            if vector is None:
                continue
            if len(vector) != self.settings.embedding_dim:
                raise EmbeddingDimMismatch(calls=calls)
            self._emit(
                "info",
                "Вызов эмбеддинга",
                event_type="llm_call",
                role="EMBEDDING",
                model=model,
                schema="",
                attempt=attempt,
                http_status=200,
                latency_ms=0,
            )
            return vector
        raise EmbeddingFailed(calls=calls)

    def _local_embeddings(self) -> bool:
        if self.settings.llm_provider == "mock":
            return True
        return (
            self.settings.llm_provider == "bridge"
            and self.settings.bridge_embedding_mode == "deterministic"
        )

    def _model(self, role: str) -> str:
        models = {
            "analysis": self.settings.llm_model_analysis,
            "fast": self.settings.llm_model_fast,
            "embedding": self.settings.llm_model_embedding,
            "fallback": self.settings.llm_model_fallback,
        }
        return models[role]

    def _timeout_sec(self, role: str) -> float:
        if self.settings.llm_provider == "mock":
            return _MOCK_TIMEOUT_SEC
        return float(self.settings.timeout_sec(role))

    def _delay(self, retry_number: int) -> float:
        base = self.settings.llm_retry_base_sec
        cap = self.settings.llm_retry_cap_sec
        backoff = min(cap, base * 2 ** (retry_number - 1))
        return float(backoff) + self._rng() * _JITTER_SEC

    def _headers(self, role: str, fixture_key: str) -> dict[str, str]:
        headers: dict[str, str] = {"X-Daas-Model-Role": ROLE_HEADER[role]}
        key = normalize_secret(self.settings.llm_api_key)
        if key:
            headers["Authorization"] = f"Bearer {key}"
        if self.settings.llm_provider == "mock":
            headers["X-Daas-Fixture-Key"] = fixture_key
        return headers

    def _post(
        self,
        path: str,
        payload: Mapping[str, Any],
        role: str,
        fixture_key: str,
        schema_name: str,
    ) -> _Outcome:
        self._acquire_rpm()
        self._acquire_slot()
        started = self._clock()
        status: int | None = None
        problem: str | None = None
        body: dict[str, Any] | None = None
        try:
            try:
                response = self._http.post(
                    path,
                    json=payload,
                    headers=self._headers(role, fixture_key),
                    timeout=self._timeout_sec(role),
                )
            except httpx.TimeoutException:
                problem = "timeout"
                self._add_metric("timeouts")
                self._add_metric("transport_failures")
            except httpx.TransportError:
                problem = "connect"
                self._add_metric("transport_failures")
            else:
                status = response.status_code
                body = _json_object(response)
                if status in _RETRYABLE_STATUS:
                    self._add_metric("transport_failures")
            self._count_request(role, status, problem)
            self._emit(
                "warn" if problem or (status in _RETRYABLE_STATUS) else "debug",
                "Ответ модели",
                event_type="llm_retry" if problem or status in _RETRYABLE_STATUS else "llm_http",
                role=ROLE_HEADER[role],
                model=self._model(role),
                schema=schema_name,
                attempt=0,
                http_status=status,
                latency_ms=max(0, int((self._clock() - started) * 1000)),
            )
            return _Outcome(status=status, body=body, problem=problem)
        finally:
            self._slots.release()

    def _acquire_slot(self) -> None:
        if self._slots.acquire(blocking=False):
            return
        self._add_metric("concurrency_waits")
        self._slots.acquire()

    def _acquire_rpm(self) -> None:
        rpm = self.settings.llm_rpm
        if self.settings.llm_provider != "real" or rpm <= 0:
            return
        while True:
            now = self._clock()
            with self._rpm_lock:
                self._starts = [item for item in self._starts if now - item < 60.0]
                if len(self._starts) < rpm:
                    self._starts.append(now)
                    return
                delay = 60.0 - (now - self._starts[0])
            self._sleep(delay if delay > 0 else 0.0)

    def _count_request(self, role: str, status: int | None, problem: str | None) -> None:
        key = str(status) if status is not None else (problem or "error")
        header = ROLE_HEADER[role]
        with self._metrics_lock:
            self.metrics.requests += 1
            self.metrics.by_role[header] = self.metrics.by_role.get(header, 0) + 1
            self.metrics.by_status[key] = self.metrics.by_status.get(key, 0) + 1

    def _add_metric(self, name: str) -> None:
        with self._metrics_lock:
            current = getattr(self.metrics, name)
            setattr(self.metrics, name, current + 1)

    def _emit(self, level: str, message: str, **fields: object) -> None:
        fields["metric"] = "llm_calls"
        logger = get_logger()
        if level == "debug":
            logger.debug(message, **fields)
        elif level == "warn":
            logger.warning(message, **fields)
        elif level == "error":
            logger.error(message, **fields)
        else:
            logger.info(message, **fields)

    def _validated(
        self,
        outcome: _Outcome,
        schema: Mapping[str, Any],
    ) -> tuple[dict[str, Any] | None, str | None]:
        if outcome.status == 422:
            return None, _short(_error_message(outcome.body))
        raw = _content_text(outcome.body)
        if raw is None:
            return None, "В ответе нет content"
        try:
            parsed = json.loads(raw)
        except json.JSONDecodeError:
            return None, "Ответ не JSON"
        if not isinstance(parsed, dict):
            return None, "Ответ не объект"
        errors = sorted(
            Draft202012Validator(schema).iter_errors(parsed),
            key=lambda item: list(item.absolute_path),
        )
        if errors:
            return None, _short(errors[0].message)
        return parsed, None


def _usage(body: dict[str, Any] | None, messages: Sequence[ChatMessage], raw: str) -> TokenUsage:
    usage = body.get("usage") if body else None
    if isinstance(usage, dict) and "total_tokens" in usage:
        total = usage.get("total_tokens")
        if isinstance(total, bool):
            total = None
        if isinstance(total, int):
            return TokenUsage(total_tokens=total, estimated=False)
        if isinstance(total, float):
            return TokenUsage(total_tokens=int(total), estimated=False)
    chars = sum(len(item.content) for item in messages) + len(raw)
    return TokenUsage(total_tokens=estimate_tokens(chars), estimated=True)


def _content_text(body: dict[str, Any] | None) -> str | None:
    if not body:
        return None
    choices = body.get("choices")
    if not isinstance(choices, list) or not choices or not isinstance(choices[0], dict):
        return None
    message = choices[0].get("message")
    if not isinstance(message, dict):
        return None
    content = message.get("content")
    if not isinstance(content, str):
        return None
    return content


def _json_object(response: httpx.Response) -> dict[str, Any] | None:
    if not response.content:
        return None
    try:
        parsed = response.json()
    except json.JSONDecodeError:
        return None
    if isinstance(parsed, dict):
        return parsed
    return None


def _vector(body: dict[str, Any] | None) -> tuple[float, ...] | None:
    if not body:
        return None
    data = body.get("data")
    if not isinstance(data, list) or not data or not isinstance(data[0], dict):
        return None
    raw = data[0].get("embedding")
    if not isinstance(raw, list):
        return None
    values: list[float] = []
    for item in raw:
        if isinstance(item, bool) or not isinstance(item, (int, float)):
            return None
        values.append(float(item))
    return tuple(values)


def _error_message(body: dict[str, Any] | None) -> str:
    if not body:
        return "Ответ не разобран"
    error = body.get("error")
    if isinstance(error, dict):
        message = error.get("message")
        if isinstance(message, str) and message.strip():
            return message.strip()
    return "Ответ не разобран"


def _short(text: str) -> str:
    compact = " ".join(text.split())
    if len(compact) <= _ERROR_TEXT_LIMIT:
        return compact
    return compact[:_ERROR_TEXT_LIMIT]


def _with_validation_error(messages: Sequence[ChatMessage], error: str) -> list[ChatMessage]:
    suffix = f"\nОшибка валидации: {error}"
    updated = list(messages)
    if updated and updated[-1].role == "user":
        last = updated[-1]
        updated[-1] = ChatMessage(last.role, last.content + suffix)
        return updated
    updated.append(ChatMessage("user", suffix[1:]))
    return updated
