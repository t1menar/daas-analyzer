"""Шаг triage: класс обновления, схема FAST и передача разделов дальше."""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

import httpx
import pytest
from jsonschema import Draft202012Validator

from daas_analyzer.config import load_settings
from daas_analyzer.db.repo import DocumentationRepository
from daas_analyzer.domain.errors import AnalyzerError
from daas_analyzer.domain.models import JobCheckpoint
from daas_analyzer.llm.client import ChatMessage, LlmClient
from daas_analyzer.log import configure_logging
from daas_analyzer.pipelines.steps.integrations import IntegrationRequest
from daas_analyzer.pipelines.steps.triage import (
    DIFF_BYTE_LIMIT,
    TRIAGE_TOKEN_LIMIT,
    ChangedFile,
    build_triage_messages,
    run_triage,
)

ROOT = Path(__file__).resolve().parents[1]
SCHEMA_PATH = ROOT / "src/daas_analyzer/pipelines/steps/triage.schema.json"
EXAMPLE = json.loads((ROOT / "testdata/triage.json").read_text(encoding="utf-8"))
INTEGRATIONS = json.loads((ROOT / "testdata/integrations.json").read_text(encoding="utf-8"))
JOB_ID = "00000000-0000-4000-8000-000000000c14"
SERVICE_ID = "00000000-0000-4000-8000-000000000c15"
TENANT_ID = "00000000-0000-4000-8000-000000000c16"
HEAD = "c" * 40
NEIGHBOR = "NEIGHBOR-SECTION-MARKER"
SECRET = "super-secret-token"
FAST_MODEL = "openai/gpt-fast-test"
ANALYSIS_MODEL = "anthropic/analysis-test"
FALLBACK_MODEL = "deepseek/fallback-test"
USAGE = {"prompt_tokens": 1, "completion_tokens": 2, "total_tokens": 3}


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


class MemoryHead:
    def __init__(self) -> None:
        self.calls: list[tuple[str, str]] = []

    def advance_documented_sha(self, service_id: str, head_sha: str) -> None:
        self.calls.append((service_id, head_sha))


def _settings(**env: str) -> Any:
    data = {
        "DAAS_ANALYZER_DATABASE_URL": (
            "postgres://daas_analyzer:change-me@postgres:5432/daas?sslmode=disable"
        ),
        "DAAS_RABBITMQ_URL": "amqp://daas:change-me@rabbitmq:5672/",
        "DAAS_LLM_PROVIDER": "mock",
        "DAAS_LLM_MAX_RETRIES": "0",
        "DAAS_LLM_MODEL_FAST": FAST_MODEL,
        "DAAS_LLM_MODEL_ANALYSIS": ANALYSIS_MODEL,
        "DAAS_LLM_MODEL_FALLBACK": FALLBACK_MODEL,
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


def _chat(content: str, usage: Mapping[str, Any] | None = None) -> httpx.Response:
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
    return httpx.Response(200, json=body)


def _dump(payload: Mapping[str, Any]) -> str:
    return json.dumps(payload, ensure_ascii=False)


def _body(request: httpx.Request) -> dict[str, Any]:
    payload = json.loads(request.content.decode("utf-8"))
    assert isinstance(payload, dict)
    return payload


def _schema_names(requests: Sequence[httpx.Request]) -> list[str]:
    return [str(_body(request)["response_format"]["json_schema"]["name"]) for request in requests]


def _user_text(request: httpx.Request) -> str:
    messages = _body(request)["messages"]
    return "\n".join(str(item["content"]) for item in messages)


def _models(requests: Sequence[httpx.Request]) -> list[str]:
    return [str(_body(request)["model"]) for request in requests]


def _roles(requests: Sequence[httpx.Request]) -> list[str]:
    return [request.headers["x-daas-model-role"] for request in requests]


def _logs(capsys: pytest.CaptureFixture[str]) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for line in capsys.readouterr().out.splitlines():
        if line.strip() == "":
            continue
        parsed = json.loads(line)
        assert isinstance(parsed, dict)
        rows.append(parsed)
    return rows


def _job(**overrides: object) -> JobCheckpoint:
    job = JobCheckpoint(job_id=JOB_ID, service_id=SERVICE_ID, status="running", attempt=1)
    for key, value in overrides.items():
        setattr(job, key, value)
    return job


def _request(commit_sha: str = HEAD) -> IntegrationRequest:
    return IntegrationRequest(
        tenant_id=TENANT_ID,
        service_id=SERVICE_ID,
        service_name="checkout",
        commit_sha=commit_sha,
    )


def _sections() -> dict[str, str]:
    return {
        "overview": "Обзор сервиса checkout.",
        "data": "Данные заказа хранятся в базе.",
        "other": NEIGHBOR,
    }


def _files(diff: str | None = None) -> list[ChangedFile]:
    text = "// комментарий к заказу\n" if diff is None else diff
    return [ChangedFile(path="internal/order.go", status="modified", diff=text)]


def _secret_diff() -> str:
    return f"TOKEN={SECRET}\n// комментарий к заказу\n"


def _cosmetic() -> dict[str, Any]:
    return {
        "class": "cosmetic",
        "reason_ru": "Поправлены комментарии и формат.",
        "affected_sections": [],
    }


def _local(slugs: Sequence[str] = ("overview",)) -> dict[str, Any]:
    return {
        "class": "local",
        "reason_ru": "Изменилось тело обработчика.",
        "affected_sections": list(slugs),
    }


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
    files: Sequence[ChangedFile] | None = None,
    *,
    sections: Mapping[str, str] | None = None,
    head: MemoryHead | None = None,
    job: JobCheckpoint | None = None,
    env: Mapping[str, str] | None = None,
) -> tuple[JobCheckpoint, MemoryHead, dict[str, str]]:
    bodies = dict(_sections() if sections is None else sections)
    recorded = head or MemoryHead()
    result = run_triage(
        job or _job(),
        _client(script, **dict(env or {})),
        list(_files() if files is None else files),
        sections=bodies,
        request=_request(),
        head=recorded,
    )
    return result, recorded, bodies


def test_triage_example_matches_schema() -> None:
    schema = json.loads(SCHEMA_PATH.read_text(encoding="utf-8"))
    Draft202012Validator(schema).validate(EXAMPLE)
    assert EXAMPLE["class"] == "local"
    assert EXAMPLE["affected_sections"] == ["overview"]


def test_prompt_lists_files_and_slugs_without_section_bodies() -> None:
    messages = build_triage_messages(_files(_secret_diff()), ["overview", "other"])
    assert [item.role for item in messages] == ["system", "user"]
    assert isinstance(messages[0], ChatMessage)
    assert "Пиши по-русски" in messages[0].content
    user = messages[1].content
    assert '"schema":"triage"' in user
    assert f'"token_ceiling":{TRIAGE_TOKEN_LIMIT}' in user
    assert "internal/order.go" in user
    assert "modified" in user
    assert "overview" in user
    assert "cosmetic" in user
    assert SECRET not in user
    assert NEIGHBOR not in user
    assert "Обзор сервиса checkout." not in user


def test_diff_list_is_cut_at_512_kib_and_drops_the_tail() -> None:
    tail = f"SECRET-TAIL-{SECRET}"
    files = [
        ChangedFile(path="a.go", status="modified", diff="BEGIN-" + ("y" * DIFF_BYTE_LIMIT) + tail),
        ChangedFile(path="b.go", status="added", diff=tail),
        ChangedFile(path="  ", status="modified", diff="skip-me-please"),
    ]
    user = build_triage_messages(files, ["overview"])[1].content
    payload = json.loads(user[user.rfind("\n") + 1 :])
    packed = payload["input"]["files"]
    encoded = json.dumps(packed, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode(
        "utf-8"
    )
    assert len(encoded) <= DIFF_BYTE_LIMIT
    assert packed[0]["path"] == "a.go"
    assert "BEGIN-" in packed[0]["diff"]
    assert tail not in user
    assert "b.go" not in user
    assert "skip-me-please" not in user


def test_ac_analyzer_009_cosmetic_keeps_sections_and_moves_sha(
    capsys: pytest.CaptureFixture[str],
) -> None:
    script = Script([_chat(_dump(_cosmetic()), USAGE)])
    bodies = _sections()
    before = dict(bodies)
    job, head, kept = _run(script, _files(_secret_diff()), sections=bodies)
    assert job.error_code is None
    assert job.status == "running"
    assert job.triage_class == "cosmetic"
    assert job.affected_sections == ()
    assert kept == before
    assert head.calls == [(SERVICE_ID, HEAD)]
    assert _schema_names(script.requests) == ["triage"]
    assert _models(script.requests) == [FAST_MODEL]
    assert _roles(script.requests) == ["FAST"]
    assert SECRET not in _user_text(script.requests[0])
    logs = _logs(capsys)
    blob = json.dumps(logs, ensure_ascii=False)
    assert SECRET not in blob
    assert _secret_diff() not in blob
    classified = [row for row in logs if row.get("event_type") == "triage_classified"]
    assert len(classified) == 1
    row = classified[0]
    assert row["level"] == "info"
    assert row["service"] == "daas-analyzer"
    assert row["step"] == "triage"
    assert row["schema"] == "triage"
    assert row["triage_class"] == "cosmetic"
    assert row["section_count"] == 0
    assert row["job_id"] == JOB_ID
    assert row["forced"] is False
    assert isinstance(row["diff_bytes"], int)
    assert isinstance(row["tokens"], int)
    advanced = [item for item in logs if item.get("event_type") == "triage_sha_advanced"]
    assert len(advanced) == 1
    assert advanced[0]["documented_sha"] == HEAD


def test_local_passes_affected_sections_to_minimal_edit() -> None:
    script = Script(
        [
            _chat(_dump(_local(["overview"])), USAGE),
            _chat(_dump(_minimal(["overview"])), USAGE),
        ]
    )
    bodies = _sections()
    before = dict(bodies)
    job, head, kept = _run(script, _files(_secret_diff()), sections=bodies)
    assert job.error_code is None
    assert job.triage_class == "local"
    assert job.affected_sections == ("overview",)
    assert kept == before
    assert head.calls == []
    assert _schema_names(script.requests) == ["triage", "minimal_edit"]
    assert _models(script.requests) == [FAST_MODEL, ANALYSIS_MODEL]
    assert _roles(script.requests) == ["FAST", "ANALYSIS"]
    edit = _user_text(script.requests[1])
    assert "overview" in edit
    assert "Обзор сервиса checkout." in edit
    assert NEIGHBOR not in edit
    assert SECRET not in _user_text(script.requests[0])


def test_structural_passes_sections_to_integrations_and_minimal_edit() -> None:
    payload = {
        "class": "structural",
        "reason_ru": "Появился клиент оплаты.",
        "affected_sections": ["overview", "data"],
    }
    script = Script(
        [
            _chat(_dump(payload), USAGE),
            _chat(_dump(INTEGRATIONS), USAGE),
            _chat(_dump(_minimal(["overview", "data"])), USAGE),
        ]
    )
    job, head, kept = _run(script, _files(_secret_diff()))
    assert job.error_code is None
    assert job.triage_class == "structural"
    assert job.affected_sections == ("overview", "data")
    assert kept["other"] == NEIGHBOR
    assert head.calls == []
    assert _schema_names(script.requests) == ["triage", "integrations", "minimal_edit"]
    assert _roles(script.requests) == ["FAST", "ANALYSIS", "ANALYSIS"]
    edit = _user_text(script.requests[2])
    assert "overview" in edit
    assert "data" in edit
    assert NEIGHBOR not in edit


def test_full_reanalysis_does_not_edit_or_move_sha() -> None:
    payload = {
        "class": "full_reanalysis",
        "reason_ru": "Затронуто больше половины разделов.",
        "affected_sections": [],
    }
    script = Script([_chat(_dump(payload), USAGE)])
    job, head, kept = _run(script)
    assert job.error_code is None
    assert job.triage_class == "full_reanalysis"
    assert job.affected_sections == ()
    assert kept["overview"] == "Обзор сервиса checkout."
    assert head.calls == []
    assert _schema_names(script.requests) == ["triage"]


def test_estimate_over_8000_forces_full_reanalysis_without_call(
    capsys: pytest.CaptureFixture[str],
) -> None:
    files = [
        ChangedFile(path="big.go", status="modified", diff=f"TOKEN={SECRET}\n" + ("x" * 40000))
    ]
    job, head, kept = _run(Script([]), files)
    assert job.error_code is None
    assert job.triage_class == "full_reanalysis"
    assert job.affected_sections == ()
    assert head.calls == []
    assert kept["other"] == NEIGHBOR
    logs = _logs(capsys)
    blob = json.dumps(logs, ensure_ascii=False)
    assert SECRET not in blob
    classified = [row for row in logs if row.get("event_type") == "triage_classified"]
    assert len(classified) == 1
    assert classified[0]["triage_class"] == "full_reanalysis"
    assert classified[0]["forced"] is True
    assert classified[0]["tokens"] == 0
    assert classified[0]["token_estimate"] > TRIAGE_TOKEN_LIMIT


def test_invalid_llm_schema_fails_without_moving_sha(
    capsys: pytest.CaptureFixture[str],
) -> None:
    script = Script([_chat(_dump({"class": "unknown"}), USAGE), _chat("не json", USAGE)])
    bodies = _sections()
    before = dict(bodies)
    job, head, kept = _run(script, _files(_secret_diff()), sections=bodies)
    assert job.error_code == "LLM_SCHEMA"
    assert job.status == "failed"
    assert job.attempt == 1
    assert job.routing_key == "dlq.job"
    assert job.exchange == "daas.dlx"
    assert job.triage_class == ""
    assert job.affected_sections == ()
    assert kept == before
    assert head.calls == []
    assert _schema_names(script.requests) == ["triage", "triage"]
    assert _models(script.requests) == [FAST_MODEL, FALLBACK_MODEL]
    assert _roles(script.requests) == ["FAST", "FALLBACK"]
    logs = _logs(capsys)
    blob = json.dumps(logs, ensure_ascii=False)
    assert SECRET not in blob
    assert "не json" not in blob
    rejected = [row for row in logs if row.get("event_type") == "triage_rejected"]
    assert len(rejected) == 1
    assert rejected[0]["error_code"] == "LLM_SCHEMA"


def test_local_without_sections_is_llm_schema() -> None:
    script = Script([_chat(_dump(_local([])), USAGE)])
    job, head, kept = _run(script)
    assert job.error_code == "LLM_SCHEMA"
    assert job.status == "failed"
    assert job.attempt == 1
    assert head.calls == []
    assert kept["overview"] == "Обзор сервиса checkout."
    assert _schema_names(script.requests) == ["triage"]


def test_token_budget_blocks_triage_call() -> None:
    script = Script([_chat(_dump(_cosmetic()), USAGE)])
    job, head, _kept = _run(script, job=_job(token_usage=1000000))
    assert job.error_code == "TOKEN_BUDGET_EXCEEDED"
    assert job.status == "failed"
    assert script.requests == []
    assert head.calls == []


def test_sha_writer_failure_hides_the_driver_text(
    capsys: pytest.CaptureFixture[str],
) -> None:
    class Boom:
        def advance_documented_sha(self, service_id: str, head_sha: str) -> None:
            raise RuntimeError("postgres://daas:change-me@postgres:5432/daas")

    script = Script([_chat(_dump(_cosmetic()), USAGE)])
    job = run_triage(
        _job(),
        _client(script),
        _files(),
        sections=_sections(),
        request=_request(),
        head=Boom(),
    )
    assert job.error_code == "UNHANDLED"
    assert job.status == "queued"
    assert job.attempt == 2
    logs = _logs(capsys)
    blob = json.dumps(logs, ensure_ascii=False)
    assert "change-me" not in blob
    assert "postgres://" not in blob
    rejected = [row for row in logs if row.get("event_type") == "triage_rejected"]
    assert rejected[0]["error_code"] == "UNHANDLED"


def test_empty_status_and_duplicate_slug_are_omitted() -> None:
    files = [
        ChangedFile(path="keep.go", status="modified", diff="видно"),
        ChangedFile(path="drop.go", status="  ", diff="скрыто"),
    ]
    user = build_triage_messages(files, ["overview", "overview", ""])[1].content
    assert "keep.go" in user
    assert "видно" in user
    assert "скрыто" not in user
    assert "drop.go" not in user
    assert user.count('"overview"') == 1


def test_path_longer_than_the_diff_budget_is_dropped() -> None:
    tail = f"TAIL-{SECRET}"
    files = [ChangedFile(path="p" * (DIFF_BYTE_LIMIT + 80), status="modified", diff=tail)]
    user = build_triage_messages(files, ["overview"])[1].content
    assert tail not in user
    assert "pppppppppp" not in user


def test_cosmetic_without_head_does_not_fail() -> None:
    script = Script([_chat(_dump(_cosmetic()), USAGE)])
    job = run_triage(
        _job(),
        _client(script),
        _files(),
        sections=_sections(),
        request=_request(),
        head=None,
    )
    assert job.error_code is None
    assert job.status == "running"
    assert job.triage_class == "cosmetic"
    assert _schema_names(script.requests) == ["triage"]


def test_sha_writer_domain_error_is_applied(
    capsys: pytest.CaptureFixture[str],
) -> None:
    class Known:
        def advance_documented_sha(self, service_id: str, head_sha: str) -> None:
            raise AnalyzerError("UNHANDLED", "Сервис документации не найден")

    script = Script([_chat(_dump(_cosmetic()), USAGE)])
    job = run_triage(
        _job(),
        _client(script),
        _files(),
        sections=_sections(),
        request=_request(),
        head=Known(),
    )
    assert job.error_code == "UNHANDLED"
    assert job.status == "queued"
    assert job.attempt == 2
    rejected = [row for row in _logs(capsys) if row.get("event_type") == "triage_rejected"]
    assert rejected[0]["error_code"] == "UNHANDLED"


def test_bad_sha_is_rejected_before_connect() -> None:
    repo = DocumentationRepository("postgresql://daas:change-me@127.0.0.1:1/daas")
    with pytest.raises(AnalyzerError) as caught:
        repo.advance_documented_sha(SERVICE_ID, "nope")
    assert caught.value.code == "UNHANDLED"
    assert caught.value.message == "Sha документации не принят"


def test_readme_describes_cosmetic_sha_move() -> None:
    text = (ROOT / "README.md").read_text(encoding="utf-8")
    assert "Шаг triage" in text
    assert "last_documented_sha" in text
    assert "DAAS_LLM_MODEL_FAST" in text
    assert "cosmetic" in text
