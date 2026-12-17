"""Шаг api: вход LLM, правила операций и чекпоинт."""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import httpx
import pytest
from jsonschema import Draft202012Validator

from daas_analyzer.config import load_settings
from daas_analyzer.domain.models import (
    ApiContractRecord,
    ApiOperationRecord,
    JobCheckpoint,
    StepCheckpoint,
)
from daas_analyzer.llm.client import LlmClient
from daas_analyzer.llm.step import canonical_input_hash
from daas_analyzer.log import configure_logging
from daas_analyzer.pipelines.steps.api import (
    ApiInput,
    build_api_messages,
    collect_api_input,
    execute_api,
    load_api_schema,
)

JOB_ID = "00000000-0000-4000-8000-000000000911"
SERVICE_ID = "00000000-0000-4000-8000-000000000912"
COMMIT = "a" * 40
OTHER_COMMIT = "b" * 40
SECRET = "super-secret-llm-key"
MARKER = "contract-body-marker"
ROOT = Path(__file__).resolve().parents[1]
GO_ROUTE = """\
package main

import "net/http"

func main() {
    http.HandleFunc("/v1/orders", nil)
}
"""
RUST = 'fn main() {\n    println!("example.rs");\n}\n'


@pytest.fixture(autouse=True)
def _bind_logs() -> None:
    configure_logging("info")


class Script:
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


class MemorySteps:
    def __init__(self, rows: Mapping[str, StepCheckpoint] | None = None) -> None:
        self.rows = dict(rows or {})
        self.saves: list[StepCheckpoint] = []

    def load(self, job_id: str) -> dict[str, StepCheckpoint]:
        assert job_id == JOB_ID
        return dict(self.rows)

    def save(self, job_id: str, service_id: str, step: StepCheckpoint) -> None:
        assert job_id == JOB_ID
        assert service_id == SERVICE_ID
        self.rows[step.step_code] = step
        self.saves.append(step)


class MemoryCatalog:
    def __init__(self) -> None:
        self.contracts: tuple[ApiContractRecord, ...] = ()
        self.operations: tuple[ApiOperationRecord, ...] = ()
        self.writes = 0

    def replace(
        self,
        service_id: str,
        *,
        commit_sha: str,
        contracts: Sequence[ApiContractRecord],
        operations: Sequence[ApiOperationRecord],
    ) -> None:
        assert service_id == SERVICE_ID
        assert commit_sha
        self.contracts = tuple(contracts)
        self.operations = tuple(operations)
        self.writes += 1


class Clock:
    def __init__(self) -> None:
        self.moment = datetime(2026, 12, 17, 12, 0, tzinfo=UTC)

    def __call__(self) -> datetime:
        current = self.moment
        self.moment = current + timedelta(seconds=1)
        return current


def _client(
    script: Script,
    *,
    ceiling: str = "150000",
    retries: str = "0",
    sleep: Any = None,
) -> LlmClient:
    settings = load_settings(
        {
            "DAAS_ANALYZER_DATABASE_URL": (
                "postgres://daas_analyzer:change-me@postgres:5432/daas?sslmode=disable"
            ),
            "DAAS_RABBITMQ_URL": "amqp://daas:change-me@rabbitmq:5672/",
            "DAAS_LLM_PROVIDER": "mock",
            "DAAS_LLM_API_KEY": SECRET,
            "DAAS_LLM_MAX_RETRIES": retries,
            "DAAS_STEP_TOKEN_CEILING_API": ceiling,
        }
    )
    return LlmClient(
        settings,
        transport=httpx.MockTransport(script),
        rng=lambda: 0.0,
        sleep=sleep or (lambda _seconds: None),
    )


def _chat(document: Mapping[str, Any], *, usage: Mapping[str, int] | None = None) -> httpx.Response:
    body: dict[str, Any] = {
        "id": "chatcmpl-test",
        "object": "chat.completion",
        "choices": [
            {
                "index": 0,
                "message": {
                    "role": "assistant",
                    "content": json.dumps(document, ensure_ascii=False),
                },
                "finish_reason": "stop",
            }
        ],
    }
    if usage is None:
        body["usage"] = {"prompt_tokens": 1, "completion_tokens": 2, "total_tokens": 3}
    else:
        body["usage"] = dict(usage)
    return httpx.Response(200, json=body)


def _error(status: int) -> httpx.Response:
    return httpx.Response(status, json={"error": {"message": "fail", "type": "api"}})


def _answer(**overrides: Any) -> dict[str, Any]:
    document: dict[str, Any] = {
        "operations": [
            {
                "kind": "http",
                "method": "POST",
                "path_or_name": "/v1/orders",
                "summary_ru": "Создать заказ.",
                "code_path": "README.md",
                "code_start": 1,
                "code_end": 2,
            }
        ],
        "contracts": [{"kind": "openapi", "name": "missing.yaml"}],
    }
    document.update(overrides)
    return document


def _checkout(root: Path, source: str = GO_ROUTE) -> Path:
    (root / "main.go").write_text(source, encoding="utf-8")
    (root / "example.rs").write_text(RUST, encoding="utf-8")
    return root


def _job(**overrides: Any) -> JobCheckpoint:
    job = JobCheckpoint(job_id=JOB_ID, service_id=SERVICE_ID, status="running", attempt=1)
    for key, value in overrides.items():
        setattr(job, key, value)
    return job


def _run(
    script: Script,
    store: MemorySteps,
    catalog: MemoryCatalog,
    source: ApiInput,
    *,
    ceiling: str = "150000",
    retries: str = "0",
    sleep: Any = None,
    job: JobCheckpoint | None = None,
    fixture_key: str = "",
) -> JobCheckpoint:
    return execute_api(
        job or _job(),
        _client(script, ceiling=ceiling, retries=retries, sleep=sleep),
        store,
        catalog,
        source,
        clock=Clock(),
        fixture_key=fixture_key,
    )


def _body(request: httpx.Request) -> dict[str, Any]:
    payload = json.loads(request.content.decode("utf-8"))
    assert isinstance(payload, dict)
    return payload


def _input(request: httpx.Request) -> dict[str, Any]:
    payload = json.loads(_body(request)["messages"][1]["content"])
    assert isinstance(payload["input"], dict)
    return payload["input"]


def test_schema_accepts_fixture_and_rejects_incomplete_object() -> None:
    schema = load_api_schema()
    example = json.loads((ROOT / "testdata/api.json").read_text(encoding="utf-8"))
    Draft202012Validator(schema).validate(example)
    errors = list(Draft202012Validator(schema).iter_errors({"operations": []}))
    assert errors
    assert schema["additionalProperties"] is False
    assert schema["required"] == ["operations", "contracts"]
    assert schema["title"] == "api"


def test_api_prompt_states_rules_without_long_dashes() -> None:
    text = (ROOT / "src/daas_analyzer/prompts/api.md").read_text(encoding="utf-8")
    assert "Роль: ANALYSIS" in text
    assert "150000" in text
    assert "unparsed_files" in text
    assert "package.Service/Method" in text
    assert "publish" in text
    assert "Содержимое файла в этот JSON не копируется." in text
    assert "\u2014" not in text
    assert "\u2013" not in text


def test_default_ceiling_from_env_is_150000() -> None:
    settings = load_settings(
        {
            "DAAS_ANALYZER_DATABASE_URL": (
                "postgres://daas_analyzer:change-me@postgres:5432/daas?sslmode=disable"
            ),
            "DAAS_RABBITMQ_URL": "amqp://daas:change-me@rabbitmq:5672/",
        }
    )
    assert settings.step_token_ceiling_api == 150000
    source = ApiInput(
        repo_path="",
        commit_sha=COMMIT,
        facts=(),
        contracts=(),
        unparsed_files=(),
        parse_errors=(),
    )
    messages = build_api_messages(source, token_ceiling=settings.step_token_ceiling_api)
    payload = json.loads(messages[1].content)
    assert payload["schema"] == "api"
    assert payload["token_ceiling"] == 150000
    assert messages[0].content.startswith("Ты аналитик сервиса Documentation as a Service.")
    assert "Системный промпт" not in messages[0].content


def test_ac_analyzer_003_go_route_code_path_and_unparsed_rs(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    checkout = _checkout(tmp_path)
    source = collect_api_input(checkout, repo_path="", commit_sha=COMMIT)
    route = next(symbol for symbol in source.symbols if symbol.kind == "route")
    script = Script([_chat(_answer())])
    catalog = MemoryCatalog()
    store = MemorySteps()
    result = _run(script, store, catalog, source, fixture_key="checkout")
    captured = capsys.readouterr().out

    assert result.error_code is None
    assert result.status == "running"
    assert result.steps["api"].status == "succeeded"
    assert result.steps["api"].output["content"]["operations"][0]["code_path"] == "README.md"
    assert len(catalog.operations) == 1
    stored = catalog.operations[0]
    assert stored.kind == "openapi"
    assert stored.method == "POST"
    assert stored.path_or_name == "/v1/orders"
    assert stored.summary == "Создать заказ."
    assert stored.code_path == route.path == "main.go"
    assert stored.code_start == route.start_line
    assert stored.code_end == route.end_line
    assert stored.contract_name is None
    sent = _body(script.requests[0])
    assert sent["response_format"]["json_schema"]["name"] == "api"
    assert sent["response_format"]["json_schema"]["schema"]["title"] == "api"
    assert script.requests[0].headers["x-daas-model-role"] == "ANALYSIS"
    assert script.requests[0].headers["x-daas-fixture-key"] == "checkout"
    payload = json.loads(sent["messages"][1]["content"])
    assert payload["token_ceiling"] == 150000
    entered = payload["input"]
    rust = next(item for item in entered["unparsed_files"] if item["path"] == "example.rs")
    assert rust["reason"] == "unsupported"
    assert "example.rs" in rust["text"]
    fact = next(item for item in entered["facts"] if item["kind"] == "route")
    assert set(fact) == {"path", "start_line", "end_line", "symbol", "kind"}
    assert fact["path"] == route.path
    assert fact["symbol"] == route.symbol
    assert fact["start_line"] == route.start_line
    assert RUST not in captured
    assert SECRET not in captured
    assert "api_saved" in captured
    assert '"operation_count": 1' in captured

    restarted = _job(token_usage=0)
    second_script = Script([])
    second = _run(second_script, store, catalog, source, job=restarted)
    assert second_script.requests == []
    assert second.token_usage == 0
    assert second.steps["api"].status == "succeeded"
    assert catalog.writes == 2
    assert catalog.operations[0].code_path == "main.go"


def test_rules_drop_ungrounded_and_keep_contract_without_copying_body(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    (tmp_path / "main.go").write_text(GO_ROUTE, encoding="utf-8")
    (tmp_path / "api").mkdir()
    (tmp_path / "api" / "openapi.yaml").write_text(
        f"""
openapi: 3.0.3
info:
  title: checkout
  description: {MARKER}
paths:
  /v1/orders:
    post:
      summary: create
""",
        encoding="utf-8",
    )
    source = collect_api_input(tmp_path, repo_path="", commit_sha=COMMIT)
    document = {
        "operations": [
            {
                "kind": "http",
                "method": "post",
                "path_or_name": "/v1/orders",
                "summary_ru": "Создать заказ.",
            },
            {
                "kind": "http",
                "method": "GET",
                "path_or_name": "/missing",
                "summary_ru": "Нет такого пути.",
            },
            {
                "kind": "http",
                "method": "POST",
                "path_or_name": "/v1/orders",
                "summary_ru": "Две фразы. Вторая тоже.",
            },
            {
                "kind": "grpc",
                "method": "Charge",
                "path_or_name": "Charge",
                "summary_ru": "Короткое имя не принимается.",
            },
        ],
        "contracts": [],
    }
    script = Script([_chat(document)])
    catalog = MemoryCatalog()
    result = _run(script, MemorySteps(), catalog, source)
    captured = capsys.readouterr().out
    assert result.steps["api"].status == "succeeded"
    assert len(catalog.operations) == 1
    assert catalog.operations[0].method == "POST"
    assert catalog.operations[0].contract_name == "api/openapi.yaml"
    assert catalog.operations[0].contract_kind == "openapi"
    assert catalog.contracts[0].spec["info"]["description"] == MARKER
    entered = _input(script.requests[0])
    assert entered["contracts"][0]["name"] == "api/openapi.yaml"
    assert "spec" not in entered["contracts"][0]
    assert MARKER not in script.requests[0].content.decode("utf-8")
    assert all(item["path"] != "api/openapi.yaml" for item in entered["unparsed_files"])
    assert MARKER not in captured
    saved = json.dumps(result.steps["api"].output, ensure_ascii=False)
    assert MARKER not in saved


def test_grpc_and_broker_need_a_contract_or_parser_fact(tmp_path: Path) -> None:
    (tmp_path / "main.go").write_text(
        """\
package main

import "google.golang.org/grpc"

func (s *Server) Charge(ctx context.Context) error { return nil }

func main() {
    gs := grpc.NewServer()
    pb.RegisterBillingServer(gs, &Server{})
}
""",
        encoding="utf-8",
    )
    (tmp_path / "api").mkdir()
    (tmp_path / "api" / "billing.proto").write_text(
        """
syntax = "proto3";
package billing;
service Billing {
  rpc Charge (ChargeRequest) returns (ChargeResponse);
}
""",
        encoding="utf-8",
    )
    (tmp_path / "asyncapi.yaml").write_text(
        """
asyncapi: "2.6.0"
channels:
  stock.reserved:
    publish:
      message:
        payload:
          type: string
""",
        encoding="utf-8",
    )
    (tmp_path / "publish.go").write_text(
        """\
package bus

func Publish() {
    _ = "stock.reserved"
}
""",
        encoding="utf-8",
    )
    source = collect_api_input(tmp_path, repo_path="", commit_sha=COMMIT)
    document = {
        "operations": [
            {
                "kind": "grpc",
                "method": "billing.Billing/Charge",
                "path_or_name": "billing.Billing/Charge",
                "summary_ru": "Списать средства.",
            },
            {
                "kind": "broker",
                "method": "Publish",
                "path_or_name": "stock.reserved",
                "summary_ru": "Публикует резерв.",
            },
            {
                "kind": "broker",
                "method": "consume",
                "path_or_name": "unknown.topic",
                "summary_ru": "Чужой топик.",
            },
        ],
        "contracts": [{"kind": "proto", "name": "api/billing.proto"}],
    }
    catalog = MemoryCatalog()
    _run(Script([_chat(document)]), MemorySteps(), catalog, source)
    by_kind = {item.kind: item for item in catalog.operations}
    assert set(by_kind) == {"proto", "asyncapi"}
    charge = by_kind["proto"]
    assert charge.method == "billing.Billing/Charge"
    assert charge.contract_name == "api/billing.proto"
    assert charge.code_path == "main.go"
    assert charge.code_start == next(
        symbol.start_line for symbol in source.symbols if symbol.symbol == "Server.Charge"
    )
    published = by_kind["asyncapi"]
    assert published.method == "publish"
    assert published.path_or_name == "stock.reserved"
    assert published.contract_name == "asyncapi.yaml"


def test_verb_specific_route_wins_over_handle_func(tmp_path: Path) -> None:
    (tmp_path / "routes.go").write_text(
        """\
package routes

import "github.com/gin-gonic/gin"

func main() {
    r.GET("/v1/orders", nil)
    r.POST("/v1/orders", nil)
}
""",
        encoding="utf-8",
    )
    source = collect_api_input(tmp_path, repo_path="", commit_sha=COMMIT)
    post = next(symbol for symbol in source.symbols if symbol.symbol == "POST /v1/orders")
    document = {
        "operations": [
            {
                "kind": "http",
                "method": "POST",
                "path_or_name": "/v1/orders",
                "summary_ru": "Создать заказ.",
            },
            {
                "kind": "http",
                "method": "DELETE",
                "path_or_name": "/v1/orders",
                "summary_ru": "Такого глагола нет.",
            },
        ],
        "contracts": [],
    }
    catalog = MemoryCatalog()
    _run(Script([_chat(document)]), MemorySteps(), catalog, source)
    assert len(catalog.operations) == 1
    assert catalog.operations[0].method == "POST"
    assert catalog.operations[0].code_start == post.start_line


def test_unparsed_text_is_cut_at_400_lines(tmp_path: Path) -> None:
    (tmp_path / "main.go").write_text("package main\n", encoding="utf-8")
    lines = [f"line {index}\n" for index in range(1, 451)]
    (tmp_path / "example.rs").write_text("".join(lines), encoding="utf-8")
    source = collect_api_input(tmp_path, repo_path="", commit_sha=COMMIT)
    rust = next(item for item in source.unparsed_files if item["path"] == "example.rs")
    assert rust["truncated"] is True
    assert rust["text"].splitlines() == [f"line {index}" for index in range(1, 401)]
    assert "line 401" not in str(rust["text"])


def test_parse_error_stays_in_input_and_step_continues(tmp_path: Path) -> None:
    _checkout(tmp_path)
    (tmp_path / "openapi.yaml").write_text("openapi: [\n", encoding="utf-8")
    source = collect_api_input(tmp_path, repo_path="", commit_sha=COMMIT)
    assert source.parse_errors == ({"path": "openapi.yaml", "reason": "YAML не разбирается"},)
    catalog = MemoryCatalog()
    script = Script([_chat(_answer())])
    result = _run(script, MemorySteps(), catalog, source)
    assert result.steps["api"].status == "succeeded"
    entered = _input(script.requests[0])
    assert entered["parse_errors"] == [{"path": "openapi.yaml", "reason": "YAML не разбирается"}]
    assert "openapi: [" not in script.requests[0].content.decode("utf-8")
    assert catalog.operations[0].code_path == "main.go"


def test_invalid_schema_does_not_write_rows(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    source = collect_api_input(_checkout(tmp_path), repo_path="", commit_sha=COMMIT)
    broken = {"operations": [{"kind": "http"}]}
    script = Script([_chat(broken), _chat(broken)])
    catalog = MemoryCatalog()
    result = _run(script, MemorySteps(), catalog, source)
    captured = capsys.readouterr().out
    assert result.error_code == "LLM_SCHEMA"
    assert result.status == "failed"
    assert result.attempt == 1
    assert result.exchange == "daas.dlx"
    assert result.routing_key == "dlq.job"
    assert result.steps["api"].status == "failed"
    assert result.steps["api"].output == {}
    assert catalog.writes == 0
    assert [request.headers["x-daas-model-role"] for request in script.requests] == [
        "ANALYSIS",
        "FALLBACK",
    ]
    assert "api_saved" not in captured


def test_auth_401_and_403_do_not_call_fallback(tmp_path: Path) -> None:
    source = collect_api_input(_checkout(tmp_path), repo_path="", commit_sha=COMMIT)
    for status in (401, 403):
        script = Script([_error(status), _chat(_answer())])
        catalog = MemoryCatalog()
        result = _run(script, MemorySteps(), catalog, source)
        assert result.error_code == "LLM_AUTH"
        assert result.status == "failed"
        assert result.attempt == 1
        assert [request.headers["x-daas-model-role"] for request in script.requests] == ["ANALYSIS"]
        assert catalog.writes == 0


def test_transport_exhausted_queues_job(tmp_path: Path) -> None:
    source = collect_api_input(_checkout(tmp_path), repo_path="", commit_sha=COMMIT)
    script = Script([_error(429), _error(429)])
    catalog = MemoryCatalog()
    result = _run(script, MemorySteps(), catalog, source)
    assert result.error_code == "LLM_TRANSPORT"
    assert result.status == "queued"
    assert result.attempt == 2
    assert result.exchange == "daas.retry"
    assert result.routing_key == "job.init"
    assert catalog.writes == 0


def test_token_budget_does_not_call_model(tmp_path: Path) -> None:
    source = collect_api_input(_checkout(tmp_path), repo_path="", commit_sha=COMMIT)
    script = Script([_chat(_answer())])
    catalog = MemoryCatalog()
    result = _run(script, MemorySteps(), catalog, source, job=_job(token_usage=1_000_000))
    assert result.error_code == "TOKEN_BUDGET_EXCEEDED"
    assert result.status == "failed"
    assert result.attempt == 1
    assert script.requests == []
    assert catalog.writes == 0
    assert "api" not in result.steps


def test_step_ceiling_rejects_write_and_exact_ceiling_passes(tmp_path: Path) -> None:
    source = collect_api_input(_checkout(tmp_path), repo_path="", commit_sha=COMMIT)
    denied = MemoryCatalog()
    failed = _run(Script([_chat(_answer())]), MemorySteps(), denied, source, ceiling="2")
    assert failed.error_code == "STEP_TOKEN_CEILING"
    assert failed.attempt == 1
    assert failed.token_usage == 0
    assert failed.steps["api"].status == "failed"
    assert denied.writes == 0
    allowed = MemoryCatalog()
    passed = _run(Script([_chat(_answer())]), MemorySteps(), allowed, source, ceiling="3")
    assert passed.error_code is None
    assert passed.steps["api"].token_usage == 3
    assert allowed.writes == 1


def test_checkpoint_with_same_hash_skips_llm(tmp_path: Path) -> None:
    source = collect_api_input(_checkout(tmp_path), repo_path="", commit_sha=COMMIT)
    client = _client(Script([]))
    messages = build_api_messages(source, token_ceiling=client.settings.step_token_ceiling_api)
    digest = canonical_input_hash(commit_sha=COMMIT, schema_name="api", messages=messages)
    saved = StepCheckpoint(
        step_code="api",
        status="succeeded",
        output={"usage_estimated": False, "content": _answer(), "tokens": 3},
        token_usage=3,
        calls=(),
        input_hash=digest,
    )
    store = MemorySteps({"api": saved})
    catalog = MemoryCatalog()
    script = Script([])
    result = execute_api(_job(), _client(script), store, catalog, source, clock=Clock())
    assert script.requests == []
    assert store.saves == []
    assert result.steps["api"] is saved
    assert result.token_usage == 0
    assert catalog.writes == 1
    assert catalog.operations[0].code_path == "main.go"


def test_invalid_checkpoint_content_is_rejected_without_llm(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    source = collect_api_input(_checkout(tmp_path), repo_path="", commit_sha=COMMIT)
    messages = build_api_messages(source, token_ceiling=150000)
    digest = canonical_input_hash(commit_sha=COMMIT, schema_name="api", messages=messages)
    saved = StepCheckpoint(
        step_code="api",
        status="succeeded",
        output={"usage_estimated": False, "content": {"name": "api"}, "tokens": 3},
        token_usage=3,
        calls=(),
        input_hash=digest,
    )
    store = MemorySteps({"api": saved})
    catalog = MemoryCatalog()
    result = _run(Script([]), store, catalog, source)
    captured = capsys.readouterr().out
    assert result.error_code is None
    assert result.steps["api"] is saved
    assert catalog.writes == 0
    assert "api_rejected" in captured
    assert "api_saved" not in captured


def test_other_commit_replaces_operations(tmp_path: Path) -> None:
    checkout = _checkout(tmp_path)
    source = collect_api_input(checkout, repo_path="", commit_sha=COMMIT)
    messages = build_api_messages(source, token_ceiling=150000)
    digest = canonical_input_hash(commit_sha=COMMIT, schema_name="api", messages=messages)
    store = MemorySteps(
        {
            "api": StepCheckpoint(
                step_code="api",
                status="succeeded",
                output={"usage_estimated": False, "content": _answer(), "tokens": 3},
                token_usage=3,
                calls=(),
                input_hash=digest,
            )
        }
    )
    health = {
        "operations": [
            {
                "kind": "http",
                "method": "GET",
                "path_or_name": "/health",
                "summary_ru": "Проверка живости.",
            }
        ],
        "contracts": [],
    }
    (checkout / "health.go").write_text(
        """\
package health

import "github.com/gin-gonic/gin"

func routes() {
    r.GET("/health", nil)
}
""",
        encoding="utf-8",
    )
    fresh = collect_api_input(checkout, repo_path="", commit_sha=OTHER_COMMIT)
    catalog = MemoryCatalog()
    result = _run(Script([_chat(health)]), store, catalog, fresh)
    assert len(result.steps["api"].calls) == 1
    assert result.steps["api"].input_hash != digest
    assert [item.path_or_name for item in catalog.operations] == ["/health"]
    assert catalog.operations[0].code_path == "health.go"


def test_previous_project_map_checkpoint_stays(tmp_path: Path) -> None:
    source = collect_api_input(_checkout(tmp_path), repo_path="", commit_sha=COMMIT)
    previous = StepCheckpoint(
        step_code="project_map",
        status="succeeded",
        output={"content": {"name": "keep"}},
        token_usage=4,
        calls=(),
        input_hash="abc",
    )
    store = MemorySteps({"project_map": previous})
    result = _run(Script([_chat(_answer())]), store, MemoryCatalog(), source)
    assert store.rows["project_map"] is previous
    assert result.steps["project_map"].output["content"]["name"] == "keep"
    assert [item.step_code for item in store.saves] == ["api", "api"]


def test_collect_uses_repo_path_and_rejects_escape(tmp_path: Path) -> None:
    checkout = tmp_path / "clone"
    service = checkout / "services" / "checkout"
    service.mkdir(parents=True)
    _checkout(service)
    (checkout / "example.rs").write_text("fn outside() {}\n", encoding="utf-8")
    collected = collect_api_input(checkout, repo_path="services/checkout", commit_sha=COMMIT)
    assert collected.repo_path == "services/checkout"
    assert any(item["path"] == "example.rs" for item in collected.unparsed_files)
    assert "fn outside" not in json.dumps(list(collected.unparsed_files), ensure_ascii=False)
    with pytest.raises(ValueError, match="выходит за каталог"):
        collect_api_input(checkout, repo_path="../secret", commit_sha=COMMIT)
    with pytest.raises(ValueError, match="не найден"):
        collect_api_input(checkout, repo_path="missing", commit_sha=COMMIT)
    outside = tmp_path / "outside"
    outside.mkdir()
    (checkout / "linked").symlink_to(outside, target_is_directory=True)
    with pytest.raises(ValueError, match="выходит за каталог"):
        collect_api_input(checkout, repo_path="linked", commit_sha=COMMIT)


def test_execute_puts_env_ceiling_into_user_message(tmp_path: Path) -> None:
    source = collect_api_input(_checkout(tmp_path), repo_path="", commit_sha=COMMIT)
    script = Script([_chat(_answer())])
    _run(script, MemorySteps(), MemoryCatalog(), source, ceiling="12345")
    payload = json.loads(_body(script.requests[0])["messages"][1]["content"])
    assert payload["token_ceiling"] == 12345
    assert payload["schema"] == "api"
    assert set(payload["input"]) == {
        "commit_sha",
        "repo_path",
        "facts",
        "contracts",
        "unparsed_files",
        "parse_errors",
    }


def test_schema_file_is_not_an_object_rejected(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    schema = tmp_path / "api.schema.json"
    schema.write_text("[]\n", encoding="utf-8")
    monkeypatch.setattr(
        "daas_analyzer.pipelines.steps.api._SCHEMA_PATH",
        schema,
    )
    with pytest.raises(ValueError, match="Схема api не объект"):
        load_api_schema()
