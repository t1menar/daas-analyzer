"""AC клиента LLM: ретраи, fallback, ключ, токены, эмбеддинги, параллелизм."""

from __future__ import annotations

import json
import threading
import time
from collections.abc import Callable, Mapping, Sequence
from typing import Any

import httpx
import pytest

from daas_analyzer.config import load_settings
from daas_analyzer.domain.errors import (
    EmbeddingDimMismatch,
    EmbeddingFailed,
    LlmAuth,
    LlmSchema,
    LlmTransport,
)
from daas_analyzer.domain.models import JobCheckpoint, StepCheckpoint
from daas_analyzer.indexing.qdrant import write_embedding_point
from daas_analyzer.llm.client import ChatMessage, LlmClient
from daas_analyzer.llm.embed import deterministic_dense
from daas_analyzer.log import configure_logging
from daas_analyzer.pipelines.steps.project_map import run_project_map

_BASE = {
    "DAAS_ANALYZER_DATABASE_URL": (
        "postgres://daas_analyzer:change-me@postgres:5432/daas?sslmode=disable"
    ),
    "DAAS_RABBITMQ_URL": "amqp://daas:change-me@rabbitmq:5672/",
}


@pytest.fixture(autouse=True)
def _bind_logs() -> None:
    """Журнал включен. Поток берется в момент записи, не при настройке."""

    configure_logging("info")


SCHEMA: dict[str, Any] = {
    "type": "object",
    "additionalProperties": False,
    "required": ["name"],
    "properties": {"name": {"type": "string", "minLength": 1}},
}
VALID = {"name": "checkout"}
VALID_TEXT = json.dumps(VALID, ensure_ascii=False, separators=(",", ":"))
PROMPT_MARKER = "PROMPT-MARKER-НЕ-ЛОГ"
RESPONSE_MARKER = "уникальныйответклиента"


class Script:
    """Очередь ответов MockTransport. Каждый вызов снимает один элемент."""

    def __init__(self, items: Sequence[httpx.Response | Exception]) -> None:
        self.items = list(items)
        self.requests: list[httpx.Request] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        if not self.items:
            raise AssertionError("скрипт мока закончился раньше клиента")
        item = self.items.pop(0)
        if isinstance(item, Exception):
            raise item
        return item


class Sleeper:
    def __init__(self) -> None:
        self.calls: list[float] = []

    def __call__(self, seconds: float) -> None:
        self.calls.append(seconds)


class ManualClock:
    def __init__(self) -> None:
        self.now = 0.0

    def time(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.now += seconds


class Sink:
    def __init__(self) -> None:
        self.points: list[tuple[str, tuple[float, ...]]] = []

    def upsert(self, point_id: str, vector: Sequence[float]) -> None:
        self.points.append((point_id, tuple(vector)))


def _settings(provider: str = "mock", **env: str) -> Any:
    data = dict(_BASE)
    data["DAAS_LLM_PROVIDER"] = provider
    data["DAAS_LLM_MAX_RETRIES"] = "3"
    if provider == "real":
        data["DAAS_LLM_API_KEY"] = "sample-key"
        data.setdefault("DAAS_LLM_RPM", "20")
    data.update(env)
    return load_settings(data)


def _client(
    script: Script,
    *,
    provider: str = "mock",
    env: Mapping[str, str] | None = None,
    raw_key: str | None = None,
    rng: Callable[[], float] | None = None,
    sleep: Callable[[float], None] | None = None,
    clock: Callable[[], float] | None = None,
) -> LlmClient:
    settings = _settings(provider, **dict(env or {}))
    if raw_key is not None:
        object.__setattr__(settings, "llm_api_key", raw_key)
    return LlmClient(
        settings,
        transport=httpx.MockTransport(script),
        rng=rng or (lambda: 0.0),
        sleep=sleep or Sleeper(),
        clock=clock,
    )


def _chat(
    content: str, usage: Mapping[str, Any] | None = None, status: int = 200
) -> httpx.Response:
    body: dict[str, Any] = {
        "id": "chatcmpl-test",
        "object": "chat.completion",
        "choices": [
            {
                "index": 0,
                "message": {"role": "assistant", "content": content},
                "finish_reason": "stop",
            }
        ],
    }
    if usage is not None:
        body["usage"] = dict(usage)
    return httpx.Response(status, json=body)


def _error(status: int) -> httpx.Response:
    return httpx.Response(status, json={"error": {"message": "fail", "type": "api"}})


def _embed(values: Sequence[float], status: int = 200) -> httpx.Response:
    return httpx.Response(
        status,
        json={
            "object": "list",
            "data": [{"object": "embedding", "index": 0, "embedding": list(values)}],
        },
    )


def _messages(text: str = "карта сервиса") -> list[ChatMessage]:
    return [ChatMessage("user", text)]


def _body(request: httpx.Request) -> dict[str, Any]:
    payload = json.loads(request.content.decode("utf-8"))
    assert isinstance(payload, dict)
    return payload


def _roles(requests: Sequence[httpx.Request]) -> list[str]:
    return [request.headers["x-daas-model-role"] for request in requests]


def test_ac_analyzer_007_four_429_then_fallback_succeeds() -> None:
    script = Script([_error(429), _error(429), _error(429), _error(429), _chat(VALID_TEXT)])
    sleeper = Sleeper()
    client = _client(script, sleep=sleeper)
    job = run_project_map(
        JobCheckpoint(attempt=1, status="running"),
        client,
        _messages(),
        SCHEMA,
        fixture_key="checkout",
    )
    step = job.steps["project_map"]
    assert step.status == "succeeded"
    assert job.error_code is None
    assert job.status == "running"
    assert [call.role for call in step.calls] == [
        "ANALYSIS",
        "ANALYSIS",
        "ANALYSIS",
        "ANALYSIS",
        "FALLBACK",
    ]
    assert step.calls[-1].http_status == 200
    assert step.output["content"] == VALID
    assert _roles(script.requests) == ["ANALYSIS", "ANALYSIS", "ANALYSIS", "ANALYSIS", "FALLBACK"]
    assert [request.headers["x-daas-fixture-key"] for request in script.requests] == [
        "checkout"
    ] * 5
    assert [_body(request)["model"] for request in script.requests[:4]] == [
        "anthropic/claude-sonnet-5"
    ] * 4
    assert _body(script.requests[4])["model"] == "deepseek/deepseek-v4-pro"
    assert sleeper.calls == [1.0, 2.0, 4.0]
    assert client.metrics.fallbacks == 1
    assert client.metrics.requests == 5
    assert client.metrics.retries == 3


def test_ac_analyzer_008_401_is_llm_auth_without_fallback() -> None:
    script = Script([_error(401), _chat(VALID_TEXT)])
    sleeper = Sleeper()
    client = _client(script, sleep=sleeper)
    job = run_project_map(JobCheckpoint(attempt=1), client, _messages(), SCHEMA)
    assert job.error_code == "LLM_AUTH"
    assert job.status == "failed"
    assert job.attempt == 1
    assert job.exchange == "daas.dlx"
    assert job.routing_key == "dlq.job"
    assert [call.role for call in job.steps["project_map"].calls] == ["ANALYSIS"]
    assert job.steps["project_map"].calls[0].http_status == 401
    assert _roles(script.requests) == ["ANALYSIS"]
    assert sleeper.calls == []
    assert client.metrics.auth_failures == 1
    assert client.metrics.fallbacks == 0


def test_403_is_llm_auth_without_retry_or_fallback() -> None:
    script = Script([_error(403), _chat(VALID_TEXT)])
    client = _client(script, sleep=Sleeper())
    job = run_project_map(JobCheckpoint(attempt=2), client, _messages(), SCHEMA)
    assert job.error_code == "LLM_AUTH"
    assert job.attempt == 2
    assert _roles(script.requests) == ["ANALYSIS"]
    assert len(script.items) == 1


def test_ac_analyzer_021_authorization_has_one_bearer(
    capsys: pytest.CaptureFixture[str],
) -> None:
    script = Script([_chat(json.dumps({"name": RESPONSE_MARKER}, ensure_ascii=False))])
    client = _client(script, raw_key="  Bearer sample-key  ")
    configure_logging("info")
    result = client.complete(
        role="analysis",
        messages=_messages(PROMPT_MARKER),
        schema_name="project_map",
        schema=SCHEMA,
        fixture_key="checkout",
    )
    header = script.requests[0].headers["authorization"]
    assert header == "Bearer sample-key"
    assert header.count("Bearer") == 1
    assert result.content["name"] == RESPONSE_MARKER
    logged = capsys.readouterr().out
    assert "sample-key" not in logged
    assert PROMPT_MARKER not in logged
    assert RESPONSE_MARKER not in logged
    line = json.loads(logged.strip().splitlines()[-1])
    assert line["service"] == "daas-analyzer"
    assert line["level"] == "info"
    assert line["event_type"] == "llm_call"
    assert line["metric"] == "llm_calls"
    assert line["role"] == "ANALYSIS"
    assert line["schema"] == "project_map"
    assert line["model"] == "anthropic/claude-sonnet-5"
    assert "authorization" not in line


def test_client_normalizes_quotes_and_does_not_prefix_twice() -> None:
    script = Script([_chat(VALID_TEXT)])
    client = _client(script, raw_key='"Bearer sample-key"')
    client.complete(role="analysis", messages=_messages(), schema_name="project_map", schema=SCHEMA)
    assert script.requests[0].headers["authorization"] == "Bearer sample-key"


def test_empty_key_omits_authorization_header() -> None:
    script = Script([_chat(VALID_TEXT)])
    client = _client(script, raw_key="   ")
    client.complete(role="analysis", messages=_messages(), schema_name="project_map", schema=SCHEMA)
    assert "authorization" not in script.requests[0].headers


def test_ac_analyzer_027_estimated_tokens_hit_step_ceiling() -> None:
    raw = VALID_TEXT
    prompt = "п" * (320004 - len(raw))
    assert len(prompt) + len(raw) == 320004
    script = Script([_chat(raw)])
    client = _client(script)
    previous = StepCheckpoint(
        step_code="modules",
        status="succeeded",
        output={"usage_estimated": False},
        token_usage=15,
        calls=(),
    )
    job = JobCheckpoint(attempt=1, status="running", token_usage=15)
    job.steps["modules"] = previous
    result = run_project_map(job, client, _messages(prompt), SCHEMA)
    assert result.error_code == "STEP_TOKEN_CEILING"
    assert result.status == "failed"
    assert result.attempt == 1
    assert result.steps["modules"].status == "succeeded"
    assert result.steps["modules"].token_usage == 15
    assert result.steps["project_map"].status == "failed"
    assert result.token_usage == 15
    assert len(script.requests) == 1


def test_exact_step_ceiling_still_succeeds() -> None:
    raw = VALID_TEXT
    prompt = "а" * (320000 - len(raw))
    assert len(prompt) + len(raw) == 320000
    script = Script([_chat(raw)])
    client = _client(script)
    job = run_project_map(JobCheckpoint(), client, _messages(prompt), SCHEMA)
    assert job.steps["project_map"].status == "succeeded"
    assert job.steps["project_map"].token_usage == 80000
    assert job.error_code is None


def test_ac_analyzer_034_forty_chars_are_ten_estimated_tokens() -> None:
    raw = VALID_TEXT
    prompt = "б" * (40 - len(raw))
    assert len(prompt) + len(raw) == 40
    script = Script([_chat(raw)])
    client = _client(script)
    job = run_project_map(JobCheckpoint(token_usage=0), client, _messages(prompt), SCHEMA)
    step = job.steps["project_map"]
    assert step.status == "succeeded"
    assert step.token_usage == 10
    assert job.token_usage == 10
    assert step.output["usage_estimated"] is True
    assert step.output["content"] == VALID


def test_provider_usage_is_recorded_without_estimate() -> None:
    usage = {"prompt_tokens": 3, "completion_tokens": 4, "total_tokens": 7}
    script = Script([_chat(VALID_TEXT, usage=usage)])
    client = _client(script)
    job = run_project_map(JobCheckpoint(), client, _messages("короткий"), SCHEMA)
    step = job.steps["project_map"]
    assert step.token_usage == 7
    assert job.token_usage == 7
    assert step.output["usage_estimated"] is False


def test_ac_analyzer_030_three_embedding_500_fail() -> None:
    script = Script([_error(500), _error(500), _error(500), _embed([0.1] * 1024)])
    client = _client(script, provider="real", env={"DAAS_LLM_RPM": "100"})
    with pytest.raises(EmbeddingFailed) as exc:
        client.embed("checkout")
    assert exc.value.code == "EMBEDDING_FAILED"
    assert len(script.requests) == 3
    assert len(script.items) == 1
    assert all(request.url.path == "/v1/embeddings" for request in script.requests)
    assert [_body(request)["model"] for request in script.requests] == ["timeweb/bge-m3"] * 3
    assert _roles(script.requests) == ["EMBEDDING", "EMBEDDING", "EMBEDDING"]
    assert client.metrics.fallbacks == 0


def test_embedding_500_then_200_returns_vector() -> None:
    vector = [0.25] * 1024
    script = Script([_error(502), _error(503), _embed(vector)])
    sleeper = Sleeper()
    client = _client(script, provider="real", env={"DAAS_LLM_RPM": "100"}, sleep=sleeper)
    assert client.embed("текст") == tuple(vector)
    assert len(script.requests) == 3
    assert sleeper.calls == [1.0, 2.0]


def test_ac_analyzer_031_short_vector_does_not_write_point() -> None:
    script = Script([_embed([0.5] * 1023), _embed([0.5] * 1024)])
    client = _client(script, provider="real", env={"DAAS_LLM_RPM": "100"})
    sink = Sink()
    with pytest.raises(EmbeddingDimMismatch) as exc:
        write_embedding_point(client, "checkout", "point-1", sink)
    assert exc.value.code == "EMBEDDING_DIM_MISMATCH"
    assert sink.points == []
    assert len(script.requests) == 1


def test_matching_vector_is_written_once() -> None:
    vector = [0.125] * 1024
    script = Script([_embed(vector)])
    client = _client(script, provider="real", env={"DAAS_LLM_RPM": "100"})
    sink = Sink()
    write_embedding_point(client, "checkout", "point-1", sink)
    assert sink.points == [("point-1", tuple(vector))]


def test_ac_analyzer_036_third_request_waits_inside_process() -> None:
    release = threading.Event()
    seen: list[int] = []
    lock = threading.Lock()

    def handler(request: httpx.Request) -> httpx.Response:
        with lock:
            seen.append(1)
            count = len(seen)
        if count <= 2:
            assert release.wait(5)
        return _chat(VALID_TEXT)

    settings = _settings("mock", DAAS_LLM_MAX_CONCURRENCY="2")
    client = LlmClient(
        settings,
        transport=httpx.MockTransport(handler),
        rng=lambda: 0.0,
        sleep=Sleeper(),
    )
    errors: list[BaseException] = []
    results: list[str] = []

    def worker() -> None:
        try:
            result = client.complete(
                role="analysis",
                messages=_messages(),
                schema_name="project_map",
                schema=SCHEMA,
            )
            results.append(result.role)
        except BaseException as exc:  # noqa: BLE001 - поток должен отдать любую ошибку
            errors.append(exc)

    threads = [threading.Thread(target=worker, daemon=True) for _ in range(3)]
    for thread in threads:
        thread.start()
    deadline = time.monotonic() + 2
    while time.monotonic() < deadline and len(seen) < 2:
        time.sleep(0.01)
    time.sleep(0.15)
    try:
        assert len(seen) == 2
        assert errors == []
    finally:
        release.set()
    for thread in threads:
        thread.join(timeout=5)
        assert not thread.is_alive()
    assert errors == []
    assert results == ["ANALYSIS", "ANALYSIS", "ANALYSIS"]
    assert len(seen) == 3
    assert client.metrics.concurrency_waits >= 1


def test_ac_analyzer_052_eight_invalid_payloads_are_llm_schema() -> None:
    invalid = _chat('{"name":1}')
    script = Script([invalid] * 8)
    sleeper = Sleeper()
    client = _client(script, sleep=sleeper)
    job = run_project_map(JobCheckpoint(attempt=1), client, _messages("вход"), SCHEMA)
    assert job.error_code == "LLM_SCHEMA"
    assert job.status == "failed"
    assert job.attempt == 1
    calls = job.steps["project_map"].calls
    assert [call.role for call in calls].count("ANALYSIS") == 4
    assert [call.role for call in calls].count("FALLBACK") == 4
    assert len(script.requests) == 8
    assert sleeper.calls == [1.0, 2.0, 4.0, 1.0, 2.0, 4.0]
    analysis_user = _body(script.requests[3])["messages"][-1]["content"]
    assert "Ошибка валидации" in analysis_user
    assert _body(script.requests[4])["messages"][-1]["content"] == "вход"
    assert client.metrics.schema_failures == 8


def test_invalid_json_retries_then_accepts_valid_payload() -> None:
    script = Script([_chat("не json"), _chat(VALID_TEXT)])
    client = _client(script)
    result = client.complete(
        role="analysis",
        messages=_messages("исходный"),
        schema_name="project_map",
        schema=SCHEMA,
    )
    assert result.content == VALID
    assert len(script.requests) == 2
    assert "Ошибка валидации" in _body(script.requests[1])["messages"][-1]["content"]
    assert "исходный" in _body(script.requests[1])["messages"][-1]["content"]
    assert _roles(script.requests) == ["ANALYSIS", "ANALYSIS"]


def test_invalid_json_on_both_roles_is_llm_schema() -> None:
    script = Script([_chat("{")] * 8)
    client = _client(script)
    with pytest.raises(LlmSchema) as exc:
        client.complete(
            role="analysis", messages=_messages(), schema_name="project_map", schema=SCHEMA
        )
    assert exc.value.code == "LLM_SCHEMA"
    assert [call.role for call in exc.value.calls].count("ANALYSIS") == 4
    assert [call.role for call in exc.value.calls].count("FALLBACK") == 4


def test_transport_budget_is_shared_with_schema_budget() -> None:
    script = Script(
        [_error(429), _error(500), _chat("не json"), _chat('{"name":1}'), _chat(VALID_TEXT)]
    )
    client = _client(script)
    result = client.complete(
        role="analysis",
        messages=_messages("общий"),
        schema_name="project_map",
        schema=SCHEMA,
    )
    assert result.role == "FALLBACK"
    assert _roles(script.requests) == ["ANALYSIS", "ANALYSIS", "ANALYSIS", "ANALYSIS", "FALLBACK"]
    assert _body(script.requests[4])["messages"][-1]["content"] == "общий"


def test_fast_transport_falls_back_without_analysis_model() -> None:
    script = Script([_error(504), _error(504), _error(504), _error(504), _chat(VALID_TEXT)])
    client = _client(
        script,
        env={
            "DAAS_LLM_MODEL_FAST": "fast-model",
            "DAAS_LLM_MODEL_ANALYSIS": "analysis-model",
            "DAAS_LLM_MODEL_FALLBACK": "fallback-model",
        },
    )
    result = client.complete(role="fast", messages=_messages(), schema_name="triage", schema=SCHEMA)
    assert result.model == "fallback-model"
    models = [_body(request)["model"] for request in script.requests]
    assert models[:4] == ["fast-model"] * 4
    assert models[4] == "fallback-model"
    assert "analysis-model" not in models
    assert _roles(script.requests)[0] == "FAST"


def test_fallback_transport_exhaustion_is_llm_transport() -> None:
    script = Script([_error(500)] * 8)
    client = _client(script)
    with pytest.raises(LlmTransport) as exc:
        client.complete(
            role="analysis", messages=_messages(), schema_name="project_map", schema=SCHEMA
        )
    assert exc.value.code == "LLM_TRANSPORT"
    assert [call.role for call in exc.value.calls].count("ANALYSIS") == 4
    assert [call.role for call in exc.value.calls].count("FALLBACK") == 4


@pytest.mark.parametrize("status", [408, 429, 500, 502, 503, 504])
def test_retryable_status_then_success(status: int) -> None:
    script = Script([_error(status), _chat(VALID_TEXT)])
    sleeper = Sleeper()
    client = _client(script, sleep=sleeper)
    result = client.complete(
        role="analysis", messages=_messages(), schema_name="project_map", schema=SCHEMA
    )
    assert result.content == VALID
    assert len(script.requests) == 2
    assert sleeper.calls == [1.0]


def test_timeout_and_connect_error_are_retried() -> None:
    script = Script(
        [
            httpx.ReadTimeout("timeout"),
            httpx.ConnectError("connect"),
            _chat(VALID_TEXT),
        ]
    )
    sleeper = Sleeper()
    client = _client(script, sleep=sleeper)
    result = client.complete(
        role="analysis", messages=_messages(), schema_name="project_map", schema=SCHEMA
    )
    assert result.content == VALID
    assert sleeper.calls == [1.0, 2.0]
    assert client.metrics.timeouts == 1
    assert client.metrics.transport_failures == 2


def test_non_retryable_400_does_not_change_model() -> None:
    script = Script([_error(400), _chat(VALID_TEXT)])
    client = _client(script)
    with pytest.raises(LlmTransport) as exc:
        client.complete(
            role="analysis", messages=_messages(), schema_name="project_map", schema=SCHEMA
        )
    assert exc.value.code == "LLM_TRANSPORT"
    assert [call.role for call in exc.value.calls] == ["ANALYSIS"]
    assert len(script.requests) == 1


def test_422_uses_schema_contour() -> None:
    script = Script(
        [
            httpx.Response(422, json={"error": {"message": "схема моста", "type": "schema"}}),
            _chat(VALID_TEXT),
        ]
    )
    client = _client(script)
    result = client.complete(
        role="analysis",
        messages=_messages("черновик"),
        schema_name="project_map",
        schema=SCHEMA,
    )
    assert result.content == VALID
    assert "Ошибка валидации" in _body(script.requests[1])["messages"][-1]["content"]
    assert "схема моста" in _body(script.requests[1])["messages"][-1]["content"]


def test_retry_delay_is_capped_and_includes_jitter() -> None:
    script = Script([_error(429), _error(429), _error(429), _chat(VALID_TEXT)])
    sleeper = Sleeper()
    client = _client(
        script,
        env={"DAAS_LLM_RETRY_BASE_SEC": "16", "DAAS_LLM_RETRY_CAP_SEC": "30"},
        rng=lambda: 1.0,
        sleep=sleeper,
    )
    client.complete(role="analysis", messages=_messages(), schema_name="project_map", schema=SCHEMA)
    assert sleeper.calls == [16.25, 30.25, 30.25]


def test_mock_timeout_is_five_seconds_and_bridge_uses_bridge_deadline() -> None:
    seen: list[float] = []

    def handler(request: httpx.Request) -> httpx.Response:
        timeout = request.extensions["timeout"]
        assert isinstance(timeout, dict)
        seen.append(float(timeout["read"]))
        return _chat(VALID_TEXT)

    mock_client = LlmClient(
        _settings("mock"), transport=httpx.MockTransport(handler), rng=lambda: 0.0
    )
    mock_client.complete(
        role="analysis", messages=_messages(), schema_name="project_map", schema=SCHEMA
    )
    bridge = _settings("bridge", DAAS_LLM_BRIDGE_TIMEOUT_SEC="12")
    bridge_client = LlmClient(bridge, transport=httpx.MockTransport(handler), rng=lambda: 0.0)
    bridge_client.complete(role="fast", messages=_messages(), schema_name="triage", schema=SCHEMA)
    real = _settings(
        "real",
        DAAS_LLM_TIMEOUT_ANALYSIS_SEC="181",
        DAAS_LLM_TIMEOUT_FAST_SEC="46",
        DAAS_LLM_RPM="10",
    )
    real_client = LlmClient(real, transport=httpx.MockTransport(handler), rng=lambda: 0.0)
    real_client.complete(
        role="analysis", messages=_messages(), schema_name="project_map", schema=SCHEMA
    )
    real_client.complete(role="fast", messages=_messages(), schema_name="triage", schema=SCHEMA)
    assert seen == [5.0, 12.0, 181.0, 46.0]


def test_real_rpm_waits_inside_process_without_status_429() -> None:
    script = Script([_chat(VALID_TEXT), _chat(VALID_TEXT), _chat(VALID_TEXT)])
    clock = ManualClock()
    client = _client(
        script,
        provider="real",
        env={"DAAS_LLM_RPM": "2"},
        sleep=clock.sleep,
        clock=clock.time,
    )
    for _ in range(3):
        result = client.complete(
            role="analysis", messages=_messages(), schema_name="project_map", schema=SCHEMA
        )
        assert result.content == VALID
    assert clock.now >= 60
    assert len(script.requests) == 3


def test_mock_embeddings_stay_local_and_match_det_v1() -> None:
    def forbid(request: httpx.Request) -> httpx.Response:
        raise AssertionError(request.url)

    client = LlmClient(_settings("mock"), transport=httpx.MockTransport(forbid), rng=lambda: 0.0)
    assert client.embed("checkout") == deterministic_dense("checkout")


def test_bridge_deterministic_embeddings_stay_local() -> None:
    def forbid(request: httpx.Request) -> httpx.Response:
        raise AssertionError(request.url)

    settings = _settings("bridge", DAAS_BRIDGE_EMBEDDING_MODE="deterministic")
    client = LlmClient(settings, transport=httpx.MockTransport(forbid), rng=lambda: 0.0)
    assert client.embed("checkout") == deterministic_dense("checkout")


def test_bridge_remote_embeddings_use_http() -> None:
    vector = [0.5] * 1024
    script = Script([_embed(vector)])
    settings = _settings("bridge", DAAS_BRIDGE_EMBEDDING_MODE="remote")
    client = LlmClient(settings, transport=httpx.MockTransport(script), rng=lambda: 0.0)
    assert client.embed("checkout", fixture_key="checkout") == tuple(vector)
    assert script.requests[0].url.path == "/v1/embeddings"
    assert "x-daas-fixture-key" not in script.requests[0].headers


def test_embedding_401_is_llm_auth() -> None:
    script = Script([_error(401), _embed([1.0] * 1024)])
    client = _client(script, provider="real", env={"DAAS_LLM_RPM": "10"})
    with pytest.raises(LlmAuth) as exc:
        client.embed("checkout")
    assert exc.value.code == "LLM_AUTH"
    assert len(script.requests) == 1


def test_tokens_above_remaining_job_budget_fail_the_step() -> None:
    usage = {"prompt_tokens": 1, "completion_tokens": 1, "total_tokens": 10}
    script = Script([_chat(VALID_TEXT, usage=usage)])
    client = _client(script)
    previous = StepCheckpoint(
        step_code="modules",
        status="succeeded",
        output={"usage_estimated": False},
        token_usage=999995,
        calls=(),
    )
    job = JobCheckpoint(attempt=3, status="running", token_usage=999995)
    job.steps["modules"] = previous
    result = run_project_map(job, client, _messages(), SCHEMA)
    assert result.error_code == "TOKEN_BUDGET_EXCEEDED"
    assert result.attempt == 3
    assert result.steps["modules"].status == "succeeded"
    assert result.steps["project_map"].status == "failed"
    assert result.token_usage == 999995


def test_unknown_role_is_llm_transport() -> None:
    client = _client(Script([]))
    with pytest.raises(LlmTransport) as exc:
        client.complete(
            role="other", messages=_messages(), schema_name="project_map", schema=SCHEMA
        )
    assert exc.value.code == "LLM_TRANSPORT"


def test_float_usage_is_not_estimated() -> None:
    script = Script([_chat(VALID_TEXT, usage={"total_tokens": 8.0})])
    client = _client(script)
    result = client.complete(
        role="analysis",
        messages=_messages("x"),
        schema_name="project_map",
        schema=SCHEMA,
    )
    assert result.usage.total_tokens == 8
    assert result.usage.estimated is False


def test_validation_error_appends_user_message_when_last_role_is_not_user() -> None:
    script = Script([_chat("не json"), _chat(VALID_TEXT)])
    client = _client(script)
    client.complete(
        role="analysis",
        messages=[ChatMessage("system", "система")],
        schema_name="project_map",
        schema=SCHEMA,
    )
    messages = _body(script.requests[1])["messages"]
    assert messages[0] == {"role": "system", "content": "система"}
    assert messages[1]["role"] == "user"
    assert messages[1]["content"].startswith("Ошибка валидации")


def test_embedding_bad_body_retries_then_non_json_vector_fails() -> None:
    script = Script(
        [
            httpx.Response(200, json={"data": []}),
            httpx.Response(400, json={"error": {"message": "bad"}}),
        ]
    )
    client = _client(script, provider="real", env={"DAAS_LLM_RPM": "10"})
    with pytest.raises(EmbeddingFailed):
        client.embed("текст")
    assert len(script.requests) == 2


def test_role_fallback_does_not_switch_again() -> None:
    script = Script([_chat(VALID_TEXT)])
    client = _client(
        script,
        env={"DAAS_LLM_MODEL_FALLBACK": "fallback-model"},
    )
    result = client.complete(
        role="fallback", messages=_messages(), schema_name="project_map", schema=SCHEMA
    )
    assert result.role == "FALLBACK"
    assert result.model == "fallback-model"
    assert client.metrics.fallbacks == 0


def test_job_budget_blocks_the_next_call_and_keeps_checkpoint() -> None:
    def forbid(request: httpx.Request) -> httpx.Response:
        raise AssertionError(request.url)

    client = LlmClient(_settings("mock"), transport=httpx.MockTransport(forbid), rng=lambda: 0.0)
    previous = StepCheckpoint(
        step_code="modules",
        status="succeeded",
        output={"usage_estimated": False},
        token_usage=1000000,
        calls=(),
    )
    job = JobCheckpoint(attempt=1, status="running", token_usage=1000000)
    job.steps["modules"] = previous
    result = run_project_map(job, client, _messages(), SCHEMA)
    assert result.error_code == "TOKEN_BUDGET_EXCEEDED"
    assert result.status == "failed"
    assert result.attempt == 1
    assert result.steps["modules"].status == "succeeded"
    assert "project_map" not in result.steps


def test_chat_request_uses_json_schema_response_format() -> None:
    script = Script([_chat(VALID_TEXT)])
    client = _client(script)
    client.complete(
        role="analysis", messages=_messages("текст"), schema_name="project_map", schema=SCHEMA
    )
    body = _body(script.requests[0])
    assert body["response_format"] == {
        "type": "json_schema",
        "json_schema": {"name": "project_map", "strict": True, "schema": SCHEMA},
    }
    assert body["messages"] == [{"role": "user", "content": "текст"}]
    assert set(body) == {"model", "messages", "response_format"}


def test_real_provider_does_not_send_fixture_key() -> None:
    script = Script([_chat(VALID_TEXT)])
    client = _client(script, provider="real", env={"DAAS_LLM_RPM": "10"})
    client.complete(
        role="analysis",
        messages=_messages(),
        schema_name="project_map",
        schema=SCHEMA,
        fixture_key="checkout",
    )
    assert "x-daas-fixture-key" not in script.requests[0].headers
    assert script.requests[0].headers["x-daas-model-role"] == "ANALYSIS"
    assert script.requests[0].headers["authorization"] == "Bearer sample-key"
