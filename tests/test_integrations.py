"""Шаг integrations: схема, секреты, чекпоинт и ошибки модели."""

from __future__ import annotations

import copy
import json
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import httpx
import pytest
from jsonschema import Draft202012Validator
from jsonschema.exceptions import ValidationError

from daas_analyzer.config import load_settings
from daas_analyzer.db.repo import DatabaseUnreachable
from daas_analyzer.domain.models import (
    IntegrationSnapshot,
    JobCheckpoint,
    SectionRecord,
    StepCheckpoint,
)
from daas_analyzer.llm.client import LlmClient
from daas_analyzer.log import configure_logging
from daas_analyzer.pipelines.steps.documentation import save_documentation_section
from daas_analyzer.pipelines.steps.integrations import IntegrationRequest, run_integrations
from daas_analyzer.pipelines.update import run_update

ROOT = Path(__file__).resolve().parents[1]
SCHEMA_PATH = ROOT / "src/daas_analyzer/pipelines/steps/integrations.schema.json"
EXAMPLE = json.loads((ROOT / "testdata/integrations.json").read_text(encoding="utf-8"))
INVENTORY = json.loads((ROOT / "testdata/inventory_integrations.json").read_text(encoding="utf-8"))
JOB_ID = "00000000-0000-4000-8000-000000000a10"
SERVICE_ID = "00000000-0000-4000-8000-000000000a11"
TENANT_ID = "00000000-0000-4000-8000-000000000a12"
COMMIT = "a" * 40
OTHER_COMMIT = "b" * 40
USAGE = {"prompt_tokens": 1, "completion_tokens": 2, "total_tokens": 3}
SECRET_URL = "postgres://user:secret@host/checkout"
SECRET_TOKEN = "super-secret-token"
NEIGHBOR = "NEIGHBOR-SECTION-MARKER"
FIXED_SECRET = "секрет, значение не сохраняется"
BROKEN_MERMAID = (
    "# Обзор\n\n```mermaid\nflowchart LR\n  A -->\n```\n\nРаздел сохраняется целиком.\n"
)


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


class MemoryWriter:
    def __init__(self) -> None:
        self.snapshots: list[IntegrationSnapshot] = []

    def apply(self, snapshot: IntegrationSnapshot) -> None:
        self.snapshots.append(snapshot)


class MemorySteps:
    def __init__(self) -> None:
        self.rows: dict[str, StepCheckpoint] = {}

    def load(self, job_id: str) -> dict[str, StepCheckpoint]:
        assert job_id == JOB_ID
        return dict(self.rows)

    def save(self, job_id: str, service_id: str, step: StepCheckpoint) -> None:
        assert job_id == JOB_ID
        assert service_id == SERVICE_ID
        self.rows[step.step_code] = step


class MemorySections:
    def __init__(self) -> None:
        self.sections: list[SectionRecord] = []

    def save_section(self, section: SectionRecord) -> None:
        self.sections.append(section)


class Clock:
    def __init__(self) -> None:
        self.moment = datetime(2026, 12, 17, 8, 0, tzinfo=UTC)

    def __call__(self) -> datetime:
        current = self.moment
        self.moment = current + timedelta(seconds=1)
        return current


def _settings(**env: str) -> Any:
    data = {
        "DAAS_ANALYZER_DATABASE_URL": (
            "postgres://daas_analyzer:change-me@postgres:5432/daas?sslmode=disable"
        ),
        "DAAS_RABBITMQ_URL": "amqp://daas:change-me@rabbitmq:5672/",
        "DAAS_LLM_PROVIDER": "mock",
        "DAAS_LLM_MAX_RETRIES": "3",
    }
    data.update(env)
    return load_settings(data)


def _client(script: Script, **env: str) -> LlmClient:
    return LlmClient(
        _settings(**env),
        transport=httpx.MockTransport(script),
        rng=lambda: 0.0,
        sleep=lambda _seconds: None,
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


def _dump(payload: Mapping[str, Any]) -> str:
    return json.dumps(payload, ensure_ascii=False)


def _request(
    *,
    tenant_id: str = TENANT_ID,
    service_id: str = SERVICE_ID,
    service_name: str = "checkout",
    commit_sha: str = COMMIT,
    api_text: str = "POST /v1/reservations",
    calls_text: str = "клиент inventory:8080",
    env_text: str = "",
    sql_text: str = "select id from checkout",
    known_services: tuple[str, ...] = ("inventory", "checkout"),
) -> IntegrationRequest:
    return IntegrationRequest(
        tenant_id=tenant_id,
        service_id=service_id,
        service_name=service_name,
        commit_sha=commit_sha,
        api_text=api_text,
        calls_text=calls_text,
        env_text=env_text,
        sql_text=sql_text,
        known_services=known_services,
    )


def _job(**overrides: object) -> JobCheckpoint:
    job = JobCheckpoint(
        job_id=JOB_ID,
        service_id=SERVICE_ID,
        status="running",
        attempt=1,
        token_usage=0,
    )
    for key, value in overrides.items():
        setattr(job, key, value)
    return job


def _body(request: httpx.Request) -> dict[str, Any]:
    payload = json.loads(request.content.decode("utf-8"))
    assert isinstance(payload, dict)
    return payload


def _schema_names(requests: Sequence[httpx.Request]) -> list[str]:
    return [str(_body(request)["response_format"]["json_schema"]["name"]) for request in requests]


def _user_text(request: httpx.Request) -> str:
    messages = _body(request)["messages"]
    return "\n".join(str(item["content"]) for item in messages)


def _minimal(slugs: Sequence[str]) -> dict[str, Any]:
    return {
        "sections": [
            {
                "slug": slug,
                "title": "Раздел",
                "body_md": f"Текст раздела {slug}.",
                "source_refs": [{"path": "README.md", "start_line": 1, "end_line": 2}],
            }
            for slug in slugs
        ]
    }


def _run(
    script: Script,
    payload: Mapping[str, Any] | None = None,
    *,
    request: IntegrationRequest | None = None,
    writer: MemoryWriter | None = None,
    store: MemorySteps | None = None,
    job: JobCheckpoint | None = None,
    env: Mapping[str, str] | None = None,
) -> tuple[JobCheckpoint, MemoryWriter, Script]:
    target = writer or MemoryWriter()
    if payload is not None and not script.items:
        script.items.append(_chat(_dump(payload), USAGE))
    result = run_integrations(
        job or _job(),
        _client(script, **dict(env or {})),
        request or _request(),
        writer=target,
        store=store,
        fixture_key="checkout",
        clock=Clock(),
    )
    return result, target, script


def test_integrations_schema_is_draft_2020_12() -> None:
    schema = json.loads(SCHEMA_PATH.read_text(encoding="utf-8"))
    Draft202012Validator.check_schema(schema)
    validator = Draft202012Validator(schema)
    validator.validate(EXAMPLE)
    validator.validate(INVENTORY)
    broken = copy.deepcopy(INVENTORY)
    del broken["integrations"][0]["role"]
    del broken["integrations"][0]["broker_protocol"]
    with pytest.raises(ValidationError):
        validator.validate(broken)


def test_contract_script_checks_integrations_schema() -> None:
    text = (ROOT / "scripts/check-contracts.sh").read_text(encoding="utf-8")
    assert "integrations.schema.json" in text
    assert "testdata/integrations.json" in text
    assert "testdata/inventory_integrations.json" in text
    assert "project_map.schema.json" in text
    assert "Draft202012Validator" in text


def test_ac_analyzer_040_http_row_and_fingerprint_are_prepared() -> None:
    script = Script([_chat(_dump(EXAMPLE), USAGE)])
    job, writer, script = _run(script)
    assert job.error_code is None
    assert job.steps["integrations"].status == "succeeded"
    assert len(writer.snapshots) == 1
    snapshot = writer.snapshots[0]
    row = snapshot.integrations[0]
    assert row.kind == "http"
    assert row.fingerprint == "inventory:8080"
    assert row.target_alias == "inventory"
    assert row.direction == "out"
    assert row.confidence == "high"
    assert row.contract_kind == "openapi"
    assert row.contract_ref == "createReservation"
    assert row.code_start == 15
    assert row.code_end == 40
    assert row.broker_protocol is None
    assert ("http_host", "inventory:8080") in {
        (item.kind, item.value) for item in snapshot.fingerprints
    }
    assert ("http_host", "checkout:8080") in {
        (item.kind, item.value) for item in snapshot.fingerprints
    }
    assert snapshot.databases[0].name == "checkout"
    assert snapshot.databases[0].engine == "postgresql"
    assert snapshot.key_env[0].name == "DATABASE_URL"
    assert snapshot.key_env[0].description_ru == FIXED_SECRET
    sent = _body(script.requests[0])["response_format"]["json_schema"]
    assert sent["name"] == "integrations"
    assert sent["schema"] == json.loads(SCHEMA_PATH.read_text(encoding="utf-8"))
    assert script.requests[0].headers["x-daas-model-role"] == "ANALYSIS"
    assert script.requests[0].headers["x-daas-fixture-key"] == "checkout"


def test_ac_analyzer_046_inventory_broker_is_rabbitmq_producer() -> None:
    script = Script([_chat(_dump(INVENTORY), USAGE)])
    _job_result, writer, _script = _run(
        script, INVENTORY, request=_request(service_name="inventory")
    )
    snapshot = writer.snapshots[0]
    broker = next(item for item in snapshot.integrations if item.kind == "broker")
    assert broker.broker_protocol == "rabbitmq"
    assert broker.direction == "out"
    assert broker.fingerprint == "stock.reserved"
    database = next(item for item in snapshot.integrations if item.kind == "db")
    assert database.direction == "out"
    assert database.database_name == "inventory"
    assert database.broker_protocol is None
    assert snapshot.brokers[0].kind == "topic"
    assert snapshot.brokers[0].name == "stock.reserved"
    kinds = {(item.kind, item.value) for item in snapshot.fingerprints}
    assert ("topic", "stock.reserved") in kinds
    assert ("db", "inventory") in kinds
    assert list(kinds).count(("db", "inventory")) == 1


def test_grpc_alias_is_dropped_and_consumer_direction_is_in() -> None:
    payload = {
        "integrations": [
            {
                "kind": "grpc",
                "sync_mode": "sync",
                "method": "Get",
                "endpoint": "billing.Billing/Get",
                "description_ru": "Читает счет.",
                "fingerprint": "billing.Billing",
                "target_alias": "billing.billing",
                "confidence_hint": "low",
            },
            {
                "kind": "broker",
                "sync_mode": "async",
                "method": "consume",
                "endpoint": "stock.reserved",
                "description_ru": "Читает резерв.",
                "fingerprint": "stock.reserved",
                "confidence_hint": "low",
                "role": "consumer",
                "broker_protocol": "kafka",
                "target_alias": "stock",
            },
            {
                "kind": "http",
                "sync_mode": "sync",
                "method": "GET",
                "endpoint": "http://inventory:8080/v1",
                "description_ru": "Читает остаток.",
                "fingerprint": "http://inventory:8080/v1",
                "confidence_hint": "high",
            },
        ],
        "databases": [],
        "brokers": [{"kind": "queue", "name": "stock.reserved", "description_ru": "Очередь."}],
        "fingerprints": [],
        "key_env": [
            {"name": "API_KEY", "description_ru": "значение sk-live-secret"},
            {"name": "LOG_LEVEL", "description_ru": "Уровень журнала."},
            {"name": "not_valid", "description_ru": "мимо"},
        ],
    }
    script = Script([_chat(_dump(payload), USAGE)])
    _job_result, writer, _script = _run(script, payload)
    snapshot = writer.snapshots[0]
    grpc = next(item for item in snapshot.integrations if item.kind == "grpc")
    assert grpc.fingerprint == "billing.Billing"
    assert grpc.target_alias == ""
    assert grpc.direction == "out"
    consumer = next(item for item in snapshot.integrations if item.kind == "broker")
    assert consumer.direction == "in"
    assert consumer.broker_protocol == "kafka"
    assert consumer.target_alias == "stock"
    http = next(item for item in snapshot.integrations if item.kind == "http")
    assert http.fingerprint == "inventory:8080"
    assert http.api_style is None
    names = {item.name: item.description_ru for item in snapshot.key_env}
    assert names["API_KEY"] == FIXED_SECRET
    assert names["LOG_LEVEL"] == "Уровень журнала."
    assert "not_valid" not in names
    assert "sk-live-secret" not in names["API_KEY"]
    kinds = {(item.kind, item.value) for item in snapshot.fingerprints}
    assert ("grpc_service", "billing.Billing") in kinds
    assert ("topic", "stock.reserved") in kinds
    assert ("http_host", "inventory:8080") in kinds


def test_secrets_are_removed_from_prompt_and_snapshot(
    capsys: pytest.CaptureFixture[str],
) -> None:
    payload = copy.deepcopy(EXAMPLE)
    payload["key_env"] = [
        {"name": "DATABASE_URL", "description_ru": f"строка {SECRET_URL}"},
        {"name": "LOG_LEVEL", "description_ru": "Уровень журнала."},
    ]
    payload["integrations"][0]["description_ru"] = f"вызов {SECRET_TOKEN}"
    payload["databases"][0]["description_ru"] = f"база {SECRET_URL}"
    request = _request(
        env_text=(
            f"DATABASE_URL={SECRET_URL}\nLOG_LEVEL=info\nAuthorization: Bearer {SECRET_TOKEN}\n"
        ),
        sql_text="postgres://user:secret@host/checkout",
        api_text="PROMPT-MARKER-НЕ-ЛОГ",
    )
    script = Script([_chat(_dump(payload), USAGE)])
    _job_result, writer, script = _run(script, payload, request=request)
    prompt = _user_text(script.requests[0])
    assert SECRET_TOKEN not in prompt
    assert "secret" not in prompt
    assert SECRET_URL not in prompt
    assert "PROMPT-MARKER-НЕ-ЛОГ" in prompt
    assert "LOG_LEVEL=info" not in prompt
    snapshot = writer.snapshots[0]
    blob = json.dumps(
        {
            "integrations": [item.description_ru for item in snapshot.integrations],
            "databases": [item.description_ru for item in snapshot.databases],
            "key_env": [(item.name, item.description_ru) for item in snapshot.key_env],
        },
        ensure_ascii=False,
    )
    assert "secret" not in blob
    assert SECRET_TOKEN not in blob
    assert SECRET_URL not in blob
    by_name = {item.name: item.description_ru for item in snapshot.key_env}
    assert by_name["DATABASE_URL"] == FIXED_SECRET
    logged = capsys.readouterr().out
    assert "secret" not in logged
    assert SECRET_TOKEN not in logged
    assert "PROMPT-MARKER-НЕ-ЛОГ" not in logged
    saved = [json.loads(line) for line in logged.splitlines() if line.startswith("{")]
    assert any(item.get("event_type") == "integrations_saved" for item in saved)
    assert any(item.get("step") == "integrations" for item in saved)


def test_same_input_hash_skips_llm_and_does_not_rewrite() -> None:
    store = MemorySteps()
    writer = MemoryWriter()
    job = _job()
    script = Script([_chat(_dump(EXAMPLE), USAGE)])
    first, writer, script = _run(script, writer=writer, store=store, job=job)
    assert first.steps["integrations"].status == "succeeded"
    assert store.rows["integrations"].status == "succeeded"
    assert store.rows["integrations"].input_hash
    second_script = Script([])
    second, writer, second_script = _run(second_script, writer=writer, store=store, job=job)
    assert second_script.requests == []
    assert len(writer.snapshots) == 1
    assert second.steps["integrations"].input_hash == first.steps["integrations"].input_hash
    assert second.token_usage == first.token_usage


def test_other_commit_changes_input_hash_and_calls_llm() -> None:
    store = MemorySteps()
    writer = MemoryWriter()
    first_script = Script([_chat(_dump(EXAMPLE), USAGE)])
    first, _writer, _script = _run(first_script, writer=writer, store=store)
    second_script = Script([_chat(_dump(INVENTORY), USAGE)])
    second, writer, second_script = _run(
        second_script,
        INVENTORY,
        request=_request(commit_sha=OTHER_COMMIT),
        writer=writer,
        store=store,
    )
    assert len(second_script.requests) == 1
    assert first.steps["integrations"].input_hash != second.steps["integrations"].input_hash
    assert len(writer.snapshots) == 2
    assert writer.snapshots[1].integrations[0].kind == "broker"


def test_llm_auth_does_not_call_fallback_or_writer() -> None:
    script = Script([_error(401), _chat(_dump(EXAMPLE), USAGE)])
    writer = MemoryWriter()
    job, writer, script = _run(script, writer=writer)
    assert job.error_code == "LLM_AUTH"
    assert job.status == "failed"
    assert job.attempt == 1
    assert job.exchange == "daas.dlx"
    assert job.routing_key == "dlq.job"
    assert writer.snapshots == []
    assert [request.headers["x-daas-model-role"] for request in script.requests] == ["ANALYSIS"]


def test_llm_schema_after_invalid_broker_does_not_persist() -> None:
    payload = copy.deepcopy(INVENTORY)
    del payload["integrations"][0]["role"]
    del payload["integrations"][0]["broker_protocol"]
    script = Script([_chat(_dump(payload))] * 8)
    writer = MemoryWriter()
    job, writer, script = _run(script, writer=writer)
    assert job.error_code == "LLM_SCHEMA"
    assert job.status == "failed"
    assert job.attempt == 1
    assert writer.snapshots == []
    roles = [request.headers["x-daas-model-role"] for request in script.requests]
    assert roles.count("ANALYSIS") == 4
    assert roles.count("FALLBACK") == 4


def test_llm_transport_returns_job_to_queue() -> None:
    script = Script([_error(500)] * 8)
    writer = MemoryWriter()
    job, writer, script = _run(script, writer=writer)
    assert job.error_code == "LLM_TRANSPORT"
    assert job.status == "queued"
    assert job.attempt == 2
    assert job.exchange == "daas.retry"
    assert writer.snapshots == []
    assert len(script.requests) == 8


def test_step_token_ceiling_keeps_previous_step() -> None:
    previous = StepCheckpoint(
        step_code="api",
        status="succeeded",
        output={"usage_estimated": False},
        token_usage=15,
        calls=(),
    )
    job = _job(token_usage=15)
    job.steps["api"] = previous
    usage = {"prompt_tokens": 1, "completion_tokens": 1, "total_tokens": 6}
    script = Script([_chat(_dump(EXAMPLE), usage)])
    writer = MemoryWriter()
    result, writer, _script = _run(
        script,
        writer=writer,
        job=job,
        env={"DAAS_STEP_TOKEN_CEILING_INTEGRATIONS": "5"},
    )
    assert result.error_code == "STEP_TOKEN_CEILING"
    assert result.status == "failed"
    assert result.attempt == 1
    assert result.steps["api"].status == "succeeded"
    assert result.steps["integrations"].status == "failed"
    assert writer.snapshots == []


def test_job_budget_blocks_call_and_keeps_previous_step() -> None:
    previous = StepCheckpoint(
        step_code="api",
        status="succeeded",
        output={"usage_estimated": False},
        token_usage=1000000,
        calls=(),
    )
    job = _job(token_usage=1000000)
    job.steps["api"] = previous
    script = Script([])
    writer = MemoryWriter()
    result, writer, script = _run(script, writer=writer, job=job)
    assert result.error_code == "TOKEN_BUDGET_EXCEEDED"
    assert result.status == "failed"
    assert result.attempt == 1
    assert result.steps["api"].status == "succeeded"
    assert "integrations" not in result.steps
    assert script.requests == []
    assert writer.snapshots == []


def test_writer_failure_hides_driver_text(
    capsys: pytest.CaptureFixture[str],
) -> None:
    class Boom:
        def apply(self, snapshot: IntegrationSnapshot) -> None:
            raise RuntimeError(f"dsn {SECRET_URL}")

    script = Script([_chat(_dump(EXAMPLE), USAGE)])
    job = run_integrations(
        _job(),
        _client(script),
        _request(),
        writer=Boom(),
        clock=Clock(),
    )
    assert job.error_code == "UNHANDLED"
    assert job.status == "queued"
    assert job.attempt == 2
    assert SECRET_URL not in (job.steps["integrations"].error_message or "")
    assert "secret" not in capsys.readouterr().out
    assert job.steps["integrations"].status == "failed"


def test_database_unreachable_uses_fixed_message() -> None:
    class Down:
        def apply(self, snapshot: IntegrationSnapshot) -> None:
            raise DatabaseUnreachable()

    script = Script([_chat(_dump(EXAMPLE), USAGE)])
    job = run_integrations(_job(), _client(script), _request(), writer=Down(), clock=Clock())
    assert job.error_code == "UNHANDLED"
    assert job.steps["integrations"].error_message == "Не удалось записать интеграции"
    assert "change-me" not in (job.steps["integrations"].error_message or "")


def test_ac_analyzer_028_structural_calls_integrations_and_minimal_edit() -> None:
    script = Script(
        [
            _chat(_dump(EXAMPLE), USAGE),
            _chat(_dump(_minimal(["overview", "data"])), USAGE),
        ]
    )
    writer = MemoryWriter()
    sections = {
        "overview": f"Обзор сервиса.\nDATABASE_URL={SECRET_URL}\n",
        "data": "Данные заказа хранятся в базе.",
        "other": NEIGHBOR,
    }
    job = run_update(
        _job(),
        _client(script),
        {
            "class": "structural",
            "reason_ru": "Появился клиент.",
            "affected_sections": ["overview", "data"],
        },
        sections=sections,
        request=_request(),
        writer=writer,
        clock=Clock(),
    )
    assert job.error_code is None
    assert _schema_names(script.requests) == ["integrations", "minimal_edit"]
    edit = _user_text(script.requests[1])
    assert "overview" in edit
    assert "data" in edit
    assert "Обзор сервиса." in edit
    assert NEIGHBOR not in edit
    assert "secret" not in edit
    assert SECRET_URL not in edit
    assert len(writer.snapshots) == 1
    assert [request.headers["x-daas-model-role"] for request in script.requests] == [
        "ANALYSIS",
        "ANALYSIS",
    ]


def test_structural_without_sections_is_llm_schema() -> None:
    script = Script([_chat(_dump(EXAMPLE), USAGE)])
    writer = MemoryWriter()
    job = run_update(
        _job(),
        _client(script),
        {"class": "structural", "reason_ru": "Пусто.", "affected_sections": []},
        sections={"overview": "Обзор."},
        request=_request(),
        writer=writer,
        clock=Clock(),
    )
    assert job.error_code == "LLM_SCHEMA"
    assert job.status == "failed"
    assert job.attempt == 1
    assert script.requests == []
    assert writer.snapshots == []


def test_cosmetic_update_does_not_call_integrations() -> None:
    script = Script([])
    writer = MemoryWriter()
    job = run_update(
        _job(),
        _client(script),
        {"class": "cosmetic", "reason_ru": "Форматирование.", "affected_sections": []},
        sections={"overview": "Обзор."},
        request=_request(),
        writer=writer,
    )
    assert job.error_code is None
    assert job.status == "running"
    assert script.requests == []
    assert writer.snapshots == []


def test_local_update_edits_sections_without_integrations() -> None:
    script = Script([_chat(_dump(_minimal(["overview"])), USAGE)])
    writer = MemoryWriter()
    job = run_update(
        _job(),
        _client(script),
        {"class": "local", "reason_ru": "Изменилось тело.", "affected_sections": ["overview"]},
        sections={"overview": "Обзор сервиса.", "other": NEIGHBOR},
        request=_request(),
        writer=writer,
    )
    assert job.error_code is None
    assert _schema_names(script.requests) == ["minimal_edit"]
    assert NEIGHBOR not in _user_text(script.requests[0])
    assert writer.snapshots == []


def test_integrations_failure_skips_minimal_edit() -> None:
    script = Script([_error(401), _chat(_dump(_minimal(["overview"])), USAGE)])
    writer = MemoryWriter()
    job = run_update(
        _job(),
        _client(script),
        {
            "class": "structural",
            "reason_ru": "Клиент.",
            "affected_sections": ["overview"],
        },
        sections={"overview": "Обзор."},
        request=_request(),
        writer=writer,
    )
    assert job.error_code == "LLM_AUTH"
    assert _schema_names(script.requests) == ["integrations"]
    assert writer.snapshots == []


def test_budget_after_integrations_skips_minimal_edit() -> None:
    usage = {"prompt_tokens": 1, "completion_tokens": 1, "total_tokens": 10}
    script = Script([_chat(_dump(EXAMPLE), usage), _chat(_dump(_minimal(["overview"])), usage)])
    job = run_update(
        _job(),
        _client(script, DAAS_INIT_TOKEN_BUDGET="10"),
        {
            "class": "structural",
            "reason_ru": "Клиент.",
            "affected_sections": ["overview"],
        },
        sections={"overview": "Обзор."},
        request=_request(),
        writer=MemoryWriter(),
    )
    assert job.error_code == "TOKEN_BUDGET_EXCEEDED"
    assert job.steps["integrations"].status == "succeeded"
    assert _schema_names(script.requests) == ["integrations"]


def test_ac_analyzer_041_broken_mermaid_is_kept() -> None:
    writer = MemorySections()
    job = _job()
    result = save_documentation_section(
        job,
        writer,
        service_id=SERVICE_ID,
        slug="overview",
        title="Обзор",
        body_md=BROKEN_MERMAID,
        commit_sha=COMMIT,
    )
    assert result.status == "running"
    assert result.error_code is None
    assert result is job
    assert len(writer.sections) == 1
    saved = writer.sections[0]
    assert saved.body_md == BROKEN_MERMAID
    assert "A -->" in saved.body_md
    assert "```mermaid" in saved.body_md
    assert len(saved.body_hash) == 64
