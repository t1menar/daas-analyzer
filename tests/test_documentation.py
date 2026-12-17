"""Шаг documentation: кириллица, source_ref, бюджет и реанализ."""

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
from daas_analyzer.domain.models import DocumentationSnapshot, JobCheckpoint, StepCheckpoint
from daas_analyzer.llm.client import LlmClient
from daas_analyzer.llm.step import canonical_input_hash
from daas_analyzer.log import configure_logging
from daas_analyzer.pipelines.steps.documentation import (
    build_documentation_messages,
    collect_documentation_input,
    execute_documentation,
    load_documentation_schema,
)
from daas_analyzer.pipelines.steps.integrations import IntegrationRequest
from daas_analyzer.pipelines.update import run_update

JOB_ID = "00000000-0000-4000-8000-000000000b11"
SERVICE_ID = "00000000-0000-4000-8000-000000000b12"
COMMIT = "a" * 40
OTHER = "b" * 40
SECRET = "super-secret-llm-key"
ROOT = Path(__file__).resolve().parents[1]
PROJECT_MAP = {"description_ru": "Сервис заказов."}
MODULES = {"modules": [{"name": "api", "summary_ru": "Приём заказа."}]}
OPERATIONS = [{"method": "POST", "path_or_name": "/v1/orders"}]
INTEGRATIONS = {"integrations": [{"kind": "http", "endpoint": "inventory:8080"}]}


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


class MemoryDocs:
    def __init__(self) -> None:
        self.snapshots: list[DocumentationSnapshot] = []

    def apply(self, snapshot: DocumentationSnapshot) -> None:
        assert snapshot.service_id == SERVICE_ID
        self.snapshots.append(snapshot)

    @property
    def writes(self) -> int:
        return len(self.snapshots)


class Boom:
    def apply(self, snapshot: DocumentationSnapshot) -> None:
        del snapshot
        raise RuntimeError("postgres://daas:super-secret-llm-key@db/daas")


class Clock:
    def __init__(self) -> None:
        self.moment = datetime(2026, 12, 17, 8, 0, tzinfo=UTC)

    def __call__(self) -> datetime:
        current = self.moment
        self.moment += timedelta(seconds=1)
        return current


def _client(script: Script, **env: str) -> LlmClient:
    data = {
        "DAAS_ANALYZER_DATABASE_URL": (
            "postgres://daas_analyzer:change-me@postgres:5432/daas?sslmode=disable"
        ),
        "DAAS_RABBITMQ_URL": "amqp://daas:change-me@rabbitmq:5672/",
        "DAAS_LLM_PROVIDER": "mock",
        "DAAS_LLM_API_KEY": SECRET,
        "DAAS_LLM_MAX_RETRIES": "0",
    }
    data.update(env)
    return LlmClient(
        load_settings(data),
        transport=httpx.MockTransport(script),
        rng=lambda: 0.0,
        sleep=lambda _seconds: None,
    )


def _chat(document: Mapping[str, Any], *, tokens: int = 3) -> httpx.Response:
    return httpx.Response(
        200,
        json={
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
            "usage": {
                "prompt_tokens": 1,
                "completion_tokens": tokens - 1,
                "total_tokens": tokens,
            },
        },
    )


def _error(status: int) -> httpx.Response:
    return httpx.Response(status, json={"error": {"message": "fail", "type": "api"}})


def _prose(cyrillic: int, latin: int, fence: str) -> str:
    return ("я" * cyrillic) + ("x" * latin) + "\n```python\n" + fence + "\n```\n"


def _section(
    body: str,
    *,
    slug: str = "overview",
    end: int = 1,
    path: str = "README.md",
    position: int = 0,
    parent: str | None = None,
    refs: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    return {
        "slug": slug,
        "title": "Обзор",
        "parent_slug": parent,
        "position": position,
        "body_md": body,
        "source_refs": refs
        if refs is not None
        else [{"path": path, "start_line": 1, "end_line": end}],
    }


def _doc(*sections: dict[str, Any]) -> dict[str, Any]:
    return {"sections": list(sections)}


def _edit(body: str, *, end: int, slug: str = "overview") -> dict[str, Any]:
    return {
        "sections": [
            {
                "slug": slug,
                "title": "Обзор",
                "body_md": body,
                "source_refs": [{"path": "README.md", "start_line": 1, "end_line": end}],
            }
        ]
    }


def _readme(root: Path, lines: int = 1, text: str | None = None) -> None:
    if text is None:
        body = "\n".join(f"line {index}" for index in range(1, lines + 1))
        text = f"{body}\n" if lines else ""
    (root / "README.md").write_text(text, encoding="utf-8")


def _source(root: Path, *, commit_sha: str = COMMIT) -> Any:
    return collect_documentation_input(
        root,
        repo_path="",
        commit_sha=commit_sha,
        project_map=PROJECT_MAP,
        modules=MODULES,
        operations=OPERATIONS,
        integrations=INTEGRATIONS,
    )


def _job(**overrides: Any) -> JobCheckpoint:
    job = JobCheckpoint(job_id=JOB_ID, service_id=SERVICE_ID, status="running", attempt=1)
    for key, value in overrides.items():
        setattr(job, key, value)
    return job


def _run(
    script: Script,
    store: MemorySteps,
    docs: MemoryDocs | Boom,
    source: Any,
    *,
    job: JobCheckpoint | None = None,
    change_source: str = "init",
    env: Mapping[str, str] | None = None,
    clock: Clock | None = None,
) -> JobCheckpoint:
    return execute_documentation(
        job or _job(),
        _client(script, **dict(env or {})),
        store,
        docs,
        source,
        change_source=change_source,
        clock=clock,
        fixture_key="checkout",
    )


def _request_json(request: httpx.Request) -> dict[str, Any]:
    payload = json.loads(request.content.decode("utf-8"))
    assert isinstance(payload, dict)
    return payload


def _user_payload(request: httpx.Request) -> dict[str, Any]:
    message = _request_json(request)["messages"][1]["content"]
    payload = json.loads(message)
    assert isinstance(payload, dict)
    return payload


def test_schema_accepts_fixture() -> None:
    schema = load_documentation_schema()
    example = json.loads((ROOT / "testdata/documentation.json").read_text(encoding="utf-8"))
    Draft202012Validator(schema).validate(example)
    assert schema["title"] == "documentation"
    assert schema["additionalProperties"] is False
    prompt = (ROOT / "src/daas_analyzer/prompts/documentation.md").read_text(encoding="utf-8")
    assert "350000" in prompt
    assert "overview" in prompt
    assert "\u2014" not in prompt
    assert "\u2013" not in prompt


def test_input_is_map_modules_operations_integrations_and_readme(tmp_path: Path) -> None:
    _readme(
        tmp_path,
        text="readme-marker\npostgres://user:db-pass-should-not-leak@host/checkout\n",
    )
    (tmp_path / "secret.txt").write_text("secret-file-marker", encoding="utf-8")
    source = _source(tmp_path)
    script = Script([_chat(_doc(_section(_prose(10, 10, "x" * 40))))])
    result = _run(script, MemorySteps(), MemoryDocs(), source)
    assert result.steps["documentation"].status == "succeeded"
    raw = script.requests[0].content.decode("utf-8")
    assert "db-pass-should-not-leak" not in raw
    assert "secret-file-marker" not in raw
    assert SECRET not in raw
    payload = _user_payload(script.requests[0])
    assert payload["schema"] == "documentation"
    assert payload["token_ceiling"] == 350000
    entered = payload["input"]
    assert entered["commit_sha"] == COMMIT
    assert entered["project_map"] == PROJECT_MAP
    assert entered["modules"] == MODULES
    assert entered["operations"] == OPERATIONS
    assert entered["integrations"] == INTEGRATIONS
    assert "readme-marker" in entered["readme"]
    assert "движок postgresql" in entered["readme"]
    system = _request_json(script.requests[0])["messages"][0]["content"]
    assert "Ты аналитик сервиса" in system
    assert "Не обращайся к читателю на ты" in system
    assert script.requests[0].headers["x-daas-model-role"] == "ANALYSIS"
    name = _request_json(script.requests[0])["response_format"]["json_schema"]["name"]
    assert name == "documentation"


def test_ac_analyzer_004_cyrillic_ratio_gates_the_section(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    _readme(tmp_path)
    source = _source(tmp_path)
    low = _doc(_section(_prose(4, 16, "я" * 80)))
    failed = _run(Script([_chat(low)]), MemorySteps(), MemoryDocs(), source)
    assert failed.error_code == "RUSSIAN_RATIO"
    assert failed.status == "failed"
    assert failed.attempt == 1
    assert failed.exchange == "daas.dlx"
    assert failed.routing_key == "dlq.job"
    assert failed.steps["documentation"].status == "failed"
    captured = capsys.readouterr().out
    assert "documentation_rejected" in captured
    assert "RUSSIAN_RATIO" in captured
    assert "яяяя" not in captured

    short = _doc(_section(_prose(4, 15, "x" * 80)))
    short_docs = MemoryDocs()
    accepted = _run(Script([_chat(short)]), MemorySteps(), short_docs, _source(tmp_path))
    assert accepted.error_code is None
    assert short_docs.writes == 1
    assert short_docs.snapshots[0].sections[0].body_md == short["sections"][0]["body_md"]

    half = _doc(_section(_prose(10, 10, "x" * 80)))
    half_docs = MemoryDocs()
    _readme(tmp_path, text="other readme\n")
    written = _run(Script([_chat(half)]), MemorySteps(), half_docs, _source(tmp_path))
    assert written.error_code is None
    assert written.steps["documentation"].status == "succeeded"
    assert half_docs.writes == 1
    assert half_docs.snapshots[0].source == "init"
    assert half_docs.snapshots[0].delete_missing is False


def test_ac_analyzer_005_missing_file_does_not_write(tmp_path: Path) -> None:
    _readme(tmp_path)
    docs = MemoryDocs()
    body = _prose(10, 10, "x")
    payload = _doc(_section(body, path="missing.go"))
    result = _run(Script([_chat(payload)]), MemorySteps(), docs, _source(tmp_path))
    assert result.error_code == "SOURCE_REF_MISSING"
    assert result.status == "failed"
    assert result.attempt == 1
    assert result.steps["documentation"].status == "failed"
    assert docs.writes == 0


def test_second_section_with_missing_file_rolls_back_the_batch(tmp_path: Path) -> None:
    _readme(tmp_path)
    docs = MemoryDocs()
    payload = _doc(
        _section(_prose(10, 10, "x"), slug="overview"),
        _section(_prose(10, 10, "x"), slug="api", path="missing.go", position=1),
    )
    result = _run(Script([_chat(payload)]), MemorySteps(), docs, _source(tmp_path))
    assert result.error_code == "SOURCE_REF_MISSING"
    assert docs.writes == 0


def test_ac_analyzer_006_budget_keeps_previous_step(tmp_path: Path) -> None:
    _readme(tmp_path)
    previous = StepCheckpoint(
        step_code="integrations",
        status="succeeded",
        output={"content": {"marker": "keep-integrations"}},
        token_usage=1_000_000,
        calls=(),
        input_hash="c" * 64,
    )
    store = MemorySteps({"integrations": previous})
    script = Script([_chat(_doc(_section(_prose(10, 10, "x"))))])
    docs = MemoryDocs()
    result = _run(
        script,
        store,
        docs,
        _source(tmp_path),
        job=_job(token_usage=1_000_000),
    )
    assert result.error_code == "TOKEN_BUDGET_EXCEEDED"
    assert result.status == "failed"
    assert result.attempt == 1
    assert script.requests == []
    assert docs.writes == 0
    assert "documentation" not in result.steps
    kept = result.steps["integrations"]
    assert kept.status == "succeeded"
    assert kept.token_usage == 1_000_000
    assert kept.output["content"]["marker"] == "keep-integrations"
    assert store.saves == []


def test_checkpoint_skips_llm_and_changed_commit_calls_again(tmp_path: Path) -> None:
    _readme(tmp_path, text="readme-one\n")
    payload = _doc(
        _section(_prose(10, 10, "x"), parent="overview", position=2),
    )
    payload["sections"][0]["parent_slug"] = None
    store = MemorySteps()
    docs = MemoryDocs()
    clock = Clock()
    first = _run(Script([_chat(payload)]), store, docs, _source(tmp_path), clock=clock)
    assert first.steps["documentation"].status == "succeeded"
    assert first.steps["documentation"].started_at == datetime(2026, 12, 17, 8, 0, tzinfo=UTC)
    assert first.steps["documentation"].finished_at is not None
    messages = build_documentation_messages(
        _source(tmp_path),
        token_ceiling=350000,
    )
    digest = canonical_input_hash(
        commit_sha=COMMIT,
        schema_name="documentation",
        messages=messages,
    )
    assert first.steps["documentation"].input_hash == digest
    saved = docs.snapshots[0].sections[0]
    assert saved.position == 2
    assert saved.parent_slug is None
    assert saved.source_refs[0].path == "README.md"
    assert len(saved.body_hash) == 64

    second_script = Script([])
    second = _run(second_script, store, docs, _source(tmp_path))
    assert second_script.requests == []
    assert second.error_code is None
    assert len(docs.snapshots) == 2
    assert docs.snapshots[1].sections[0].body_md == saved.body_md

    third = _run(
        Script([_chat(payload)]),
        store,
        docs,
        _source(tmp_path, commit_sha=OTHER),
    )
    assert third.steps["documentation"].input_hash != digest
    assert third.steps["documentation"].input_hash


def test_reanalyze_marks_missing_sections_for_deletion(tmp_path: Path) -> None:
    _readme(tmp_path)
    docs = MemoryDocs()
    payload = _doc(_section(_prose(10, 10, "x")))
    result = _run(
        Script([_chat(payload)]),
        MemorySteps(),
        docs,
        _source(tmp_path),
        change_source="reanalyze",
    )
    assert result.error_code is None
    assert docs.snapshots[0].source == "reanalyze"
    assert docs.snapshots[0].delete_missing is True
    assert docs.snapshots[0].replace_layout is True


def test_step_ceiling_rejects_write(tmp_path: Path) -> None:
    _readme(tmp_path)
    source = _source(tmp_path)
    docs = MemoryDocs()
    failed = _run(
        Script([_chat(_doc(_section(_prose(10, 10, "x"))), tokens=4)]),
        MemorySteps(),
        docs,
        source,
        env={"DAAS_STEP_TOKEN_CEILING_DOCUMENTATION": "3"},
    )
    assert failed.error_code == "STEP_TOKEN_CEILING"
    assert failed.attempt == 1
    assert failed.steps["documentation"].status == "failed"
    assert docs.writes == 0
    passed_docs = MemoryDocs()
    passed = _run(
        Script([_chat(_doc(_section(_prose(10, 10, "x"))), tokens=3)]),
        MemorySteps(),
        passed_docs,
        source,
        env={"DAAS_STEP_TOKEN_CEILING_DOCUMENTATION": "3"},
    )
    assert passed.error_code is None
    assert passed_docs.writes == 1


def test_invalid_schema_auth_and_transport_do_not_write(tmp_path: Path) -> None:
    _readme(tmp_path)
    source = _source(tmp_path)
    broken = {"sections": [{"slug": "overview"}]}
    schema_docs = MemoryDocs()
    schema_result = _run(
        Script([_chat(broken), _chat(broken)]),
        MemorySteps(),
        schema_docs,
        source,
    )
    assert schema_result.error_code == "LLM_SCHEMA"
    assert schema_result.attempt == 1
    assert schema_docs.writes == 0
    auth_docs = MemoryDocs()
    auth = _run(
        Script([_error(401), _chat(_doc(_section(_prose(10, 10, "x"))))]),
        MemorySteps(),
        auth_docs,
        source,
    )
    assert auth.error_code == "LLM_AUTH"
    assert auth.attempt == 1
    assert auth_docs.writes == 0
    transport_docs = MemoryDocs()
    transport = _run(Script([_error(429), _error(429)]), MemorySteps(), transport_docs, source)
    assert transport.error_code == "LLM_TRANSPORT"
    assert transport.status == "queued"
    assert transport.attempt == 2
    assert transport_docs.writes == 0


def test_schema_failure_roles_are_analysis_then_fallback(tmp_path: Path) -> None:
    _readme(tmp_path)
    broken = {"sections": [{"slug": "overview"}]}
    script = Script([_chat(broken), _chat(broken)])
    result = _run(script, MemorySteps(), MemoryDocs(), _source(tmp_path))
    assert result.error_code == "LLM_SCHEMA"
    assert [request.headers["x-daas-model-role"] for request in script.requests] == [
        "ANALYSIS",
        "FALLBACK",
    ]


def test_structural_rejections_do_not_write(tmp_path: Path) -> None:
    _readme(tmp_path, lines=3)
    good = _prose(10, 10, "x")
    cases = [
        _doc(_section(good, slug="details")),
        _doc(
            *[
                _section(good, slug="overview" if index == 0 else f"part-{index}")
                for index in range(13)
            ]
        ),
        _doc(_section(good, refs=[])),
        _doc(_section(good), _section(good, slug="overview")),
        _doc(
            _section(
                good,
                refs=[{"path": "README.md", "start_line": 3, "end_line": 1}],
            )
        ),
        _doc(_section(good, path="../secret.txt")),
    ]
    for payload in cases:
        docs = MemoryDocs()
        result = _run(Script([_chat(payload)]), MemorySteps(), docs, _source(tmp_path))
        assert docs.writes == 0
        assert result.status == "failed"
        assert result.attempt == 1
        assert result.error_code in {"LLM_SCHEMA", "SOURCE_REF_MISSING"}


def test_twelve_sections_and_broken_mermaid_are_kept(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    _readme(tmp_path)
    sections = [
        _section(_prose(10, 10, "x"), slug="overview" if index == 0 else f"part-{index}")
        for index in range(12)
    ]
    docs = MemoryDocs()
    result = _run(Script([_chat(_doc(*sections))]), MemorySteps(), docs, _source(tmp_path))
    assert result.error_code is None
    assert len(docs.snapshots[0].sections) == 12

    mermaid = (
        "Сервис оформляет заказ и пишет событие в журнал.\n\n"
        "```mermaid\nflowchart LR\n  A -->\n```\n"
    )
    phrase = "уникальнаяфразараздела"
    body = f"{phrase}\n{mermaid}"
    _readme(tmp_path, text="another\n")
    logged = MemoryDocs()
    saved = _run(Script([_chat(_doc(_section(body)))]), MemorySteps(), logged, _source(tmp_path))
    assert saved.error_code is None
    assert "A -->" in logged.snapshots[0].sections[0].body_md
    assert "```mermaid" in logged.snapshots[0].sections[0].body_md
    captured = capsys.readouterr().out
    assert "documentation_saved" in captured
    assert phrase not in captured
    assert SECRET not in captured


def test_writer_failure_hides_the_dsn(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    _readme(tmp_path)
    result = _run(
        Script([_chat(_doc(_section(_prose(10, 10, "x"))))]),
        MemorySteps(),
        Boom(),
        _source(tmp_path),
    )
    assert result.error_code == "UNHANDLED"
    assert result.status == "queued"
    assert result.attempt == 2
    assert result.steps["documentation"].status == "failed"
    assert result.steps["documentation"].error_message == "Не удалось записать документацию"
    assert "super-secret-llm-key" not in (result.steps["documentation"].error_message or "")
    assert "super-secret-llm-key" not in capsys.readouterr().out


def test_repo_path_cannot_escape_and_outside_readme_is_skipped(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="выходит за каталог"):
        collect_documentation_input(
            tmp_path,
            repo_path="../outside",
            commit_sha=COMMIT,
            project_map={},
            modules={},
            operations=[],
            integrations={},
        )
    clone = tmp_path / "clone"
    clone.mkdir()
    outside = tmp_path / "outside.md"
    outside.write_text("secret-outside-readme", encoding="utf-8")
    (clone / "README.md").symlink_to(outside)
    (clone / "main.go").write_text("package main\n", encoding="utf-8")
    source = collect_documentation_input(
        clone,
        repo_path="",
        commit_sha=COMMIT,
        project_map={},
        modules={},
        operations=[],
        integrations={},
    )
    assert "secret-outside-readme" not in source.readme
    assert source.readme == ""


def test_ac_analyzer_029_line_and_length_commit_rules(tmp_path: Path) -> None:
    _readme(tmp_path, lines=3)
    request = IntegrationRequest(
        tenant_id="00000000-0000-4000-8000-000000000b13",
        service_id=SERVICE_ID,
        service_name="checkout",
        commit_sha=COMMIT,
    )
    triage = {
        "class": "local",
        "reason_ru": "Поменялись строки.",
        "affected_sections": ["overview"],
    }

    too_far = MemoryDocs()
    far = run_update(
        _job(),
        _client(Script([_chat(_edit(_prose(10, 10, "x"), end=4))])),
        triage,
        sections={"overview": "Обзор сервиса."},
        request=request,
        checkout=tmp_path,
        documents=too_far,
    )
    assert far.error_code == "LLM_SCHEMA"
    assert far.status == "failed"
    assert far.attempt == 1
    assert too_far.writes == 0

    long_body = "я" * 20001
    too_long = MemoryDocs()
    length = run_update(
        _job(),
        _client(Script([_chat(_edit(long_body, end=1)), _chat(_edit(long_body, end=1))])),
        triage,
        sections={"overview": "Обзор сервиса."},
        request=request,
        checkout=tmp_path,
        documents=too_long,
    )
    assert length.error_code == "LLM_SCHEMA"
    assert length.attempt == 1
    assert too_long.writes == 0

    exact = "я" * 20000
    accepted = MemoryDocs()
    extra = {
        "sections": [
            _edit(exact, end=3)["sections"][0],
            {
                "slug": "neighbor",
                "title": "Сосед",
                "body_md": "я" * 30,
                "source_refs": [{"path": "README.md", "start_line": 1, "end_line": 1}],
            },
        ]
    }
    done = run_update(
        _job(),
        _client(Script([_chat(extra)])),
        triage,
        sections={"overview": "Обзор сервиса.", "neighbor": "Соседний раздел не во входе."},
        request=request,
        checkout=tmp_path,
        documents=accepted,
    )
    assert done.error_code is None
    assert accepted.writes == 1
    snapshot = accepted.snapshots[0]
    assert snapshot.source == "update"
    assert snapshot.delete_missing is False
    assert snapshot.replace_layout is False
    assert [section.slug for section in snapshot.sections] == ["overview"]
    assert snapshot.sections[0].body_md == exact
    assert snapshot.sections[0].source_refs[0].end_line == 3


def test_minimal_edit_without_checkout_does_not_require_files() -> None:
    script = Script([_chat(_edit("Текст раздела overview.", end=9))])
    job = run_update(
        _job(),
        _client(script),
        {"class": "local", "reason_ru": "Текст.", "affected_sections": ["overview"]},
        sections={"overview": "Текст раздела overview."},
        request=IntegrationRequest(
            tenant_id="00000000-0000-4000-8000-000000000b13",
            service_id=SERVICE_ID,
            service_name="checkout",
            commit_sha=COMMIT,
        ),
    )
    assert job.error_code is None
    assert len(script.requests) == 1
