"""Шаг chunks: план границ, детерминированная нарезка и стабильный id."""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import uuid4

import httpx
import pytest
from jsonschema import Draft202012Validator

from daas_analyzer.config import load_settings
from daas_analyzer.domain.chunk_id import chunk_point_id, content_hash
from daas_analyzer.domain.errors import LlmSchema
from daas_analyzer.domain.models import ChunkDraft, IndexMessage, JobCheckpoint, StepCheckpoint
from daas_analyzer.llm.client import LlmClient
from daas_analyzer.llm.embed import embedding_source_name
from daas_analyzer.llm.step import canonical_input_hash
from daas_analyzer.log import configure_logging
from daas_analyzer.pipelines.steps.chunks import (
    ChunkSection,
    ChunksInput,
    build_chunk_drafts,
    build_chunks_messages,
    collect_chunks_input,
    execute_chunks,
    load_chunks_schema,
)

ROOT = Path(__file__).resolve().parents[1]
COMMIT = "c" * 40
SERVICE = "22222222-2222-4222-8222-222222222222"
SECTION = "11111111-1111-4111-8111-111111111111"
MARKER = "CHUNK-BODY-MARKER"
SECRET = "super-secret-llm-key"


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
    def __init__(self, steps: dict[str, StepCheckpoint] | None = None) -> None:
        self.steps = {} if steps is None else dict(steps)
        self.saves: list[StepCheckpoint] = []

    def load(self, job_id: str) -> dict[str, StepCheckpoint]:
        del job_id
        return dict(self.steps)

    def save(self, job_id: str, service_id: str, step: StepCheckpoint) -> None:
        del job_id, service_id
        self.steps[step.step_code] = step
        self.saves.append(step)


class MemoryWriter:
    def __init__(self) -> None:
        self.chunks: list[ChunkDraft] = []
        self.calls = 0

    def replace(
        self,
        *,
        service_id: str,
        commit_sha: str,
        embedding_source: str,
        chunks: Sequence[ChunkDraft],
        trace_id: str,
    ) -> IndexMessage:
        del commit_sha
        self.calls += 1
        self.chunks = list(chunks)
        upserts = tuple((item.chunk_id, item.content_hash) for item in chunks)
        return IndexMessage(
            job_id="" if not upserts else str(uuid4()),
            service_id=service_id,
            attempt=1,
            embedding_source=embedding_source,
            full_rebuild=False,
            upserts=upserts,
            deletes=(),
            trace_id=trace_id,
        )


class Clock:
    def __init__(self) -> None:
        self.moment = datetime(2026, 12, 17, 8, 0, tzinfo=UTC)

    def __call__(self) -> datetime:
        current = self.moment
        self.moment = current + timedelta(seconds=1)
        return current


def test_ac_analyzer_013_uuid_ignores_text() -> None:
    first = _doc_drafts("один текст")
    second = _doc_drafts("совсем другой текст раздела")
    assert len(first) == 1
    assert len(second) == 1
    assert first[0].chunk_id == second[0].chunk_id
    assert first[0].stable_key == f"{SECTION}:0"
    assert first[0].content_hash != second[0].content_hash
    assert first[0].chunk_id == chunk_point_id("doc", SERVICE, f"{SECTION}:0")
    assert first[0].chunk_id != chunk_point_id("doc", SERVICE, f"{SECTION}:1")
    assert first[0].content_hash == content_hash("один текст")


def test_ac_analyzer_013_code_id_ignores_text(tmp_path: Path) -> None:
    left = _code_drafts(tmp_path, "aa\nbb\n")
    right = _code_drafts(tmp_path, "cc\ndd\n")
    assert left[0].chunk_id == right[0].chunk_id
    assert left[0].content_hash != right[0].content_hash
    assert left[0].chunk_id == chunk_point_id("code", SERVICE, "main.py:1:2")


def test_schema_accepts_example_and_prompt_has_no_long_dash() -> None:
    schema = load_chunks_schema()
    example = json.loads((ROOT / "testdata" / "chunks.json").read_text(encoding="utf-8"))
    Draft202012Validator(schema).validate(example)
    prompt = (ROOT / "src" / "daas_analyzer" / "prompts" / "chunks.md").read_text(encoding="utf-8")
    skill = (ROOT / "src" / "daas_analyzer" / "skills" / "chunking.md").read_text(encoding="utf-8")
    assert "\u2014" not in prompt and "\u2013" not in prompt
    assert "\u2014" not in skill and "\u2013" not in skill
    assert "1500" in prompt


def test_embedding_source_follows_provider() -> None:
    assert embedding_source_name("mock", "deterministic") == "det_v1"
    assert embedding_source_name("bridge", "deterministic") == "det_v1"
    assert embedding_source_name("bridge", "remote") == "bge_m3"
    assert embedding_source_name("real", "deterministic") == "bge_m3"


def test_model_plan_cuts_substring_and_rejects_bad_bounds() -> None:
    source = _doc_source("ABCDEFGH")
    drafts = build_chunk_drafts(
        {
            "doc_chunks": [{"section_slug": "overview", "start_char": 2, "end_char": 5}],
            "code_chunks": [],
        },
        source,
        service_id=SERVICE,
        max_chars=1500,
        max_lines=200,
    )
    assert drafts[0].text == "CDE"
    with pytest.raises(LlmSchema):
        build_chunk_drafts(
            {
                "doc_chunks": [{"section_slug": "overview", "start_char": 0, "end_char": 99}],
                "code_chunks": [],
            },
            source,
            service_id=SERVICE,
            max_chars=1500,
            max_lines=200,
        )
    with pytest.raises(LlmSchema):
        build_chunk_drafts(
            {
                "doc_chunks": [{"section_slug": "missing", "start_char": 0, "end_char": 1}],
                "code_chunks": [],
            },
            source,
            service_id=SERVICE,
            max_chars=1500,
            max_lines=200,
        )
    with pytest.raises(LlmSchema):
        build_chunk_drafts(
            {
                "doc_chunks": [{"section_slug": "overview", "start_char": 0, "end_char": 6}],
                "code_chunks": [],
            },
            source,
            service_id=SERVICE,
            max_chars=5,
            max_lines=200,
        )


def test_empty_plan_splits_headings_paragraphs_and_words() -> None:
    headed = _doc_drafts("# Один\n\nальфа\n\n## Два\n\nбета\n", max_chars=1500)
    assert [item.text.splitlines()[0] for item in headed] == ["# Один", "## Два"]
    fenced = _doc_drafts("# Один\n\n```\n# не заголовок\n```\n\nхвост\n", max_chars=1500)
    assert len(fenced) == 1
    assert "# не заголовок" in fenced[0].text
    words = _doc_drafts("альфа бета", max_chars=6)
    assert [item.text for item in words] == ["альфа", "бета"]
    hard = _doc_drafts("абвгдеж", max_chars=3)
    assert [item.text for item in hard] == ["абв", "где", "ж"]
    paragraphs = _doc_drafts("aaaa\n\nbbbb\n\ncccc", max_chars=6)
    assert all(len(item.text) <= 6 for item in paragraphs)
    assert "".join(item.text for item in paragraphs).replace("\n", "") == "aaaabbbbcccc"


def test_empty_plan_splits_long_function_and_keeps_outer(tmp_path: Path) -> None:
    lines = ["def worker():\n"] + [f"    value = {index}\n" for index in range(210)]
    (tmp_path / "main.py").write_text("".join(lines), encoding="utf-8")
    nested = "def outer():\n    def inner():\n        return 1\n    return inner\n"
    (tmp_path / "nested.py").write_text(nested, encoding="utf-8")
    wide = (
        "def wide():\n"
        + "    alpha = '"
        + ("x" * 3000)
        + "'\n"
        + "    beta = '"
        + ("y" * 3000)
        + "'\n"
    )
    (tmp_path / "wide.py").write_text(wide, encoding="utf-8")
    source = collect_chunks_input(
        tmp_path,
        repo_path="",
        commit_sha=COMMIT,
        sections=(ChunkSection(SECTION, "overview", "Обзор", "Короткий текст."),),
    )
    assert sum(1 for item in source.symbols if item.path == "nested.py") == 1
    drafts = build_chunk_drafts(
        {"doc_chunks": [], "code_chunks": []},
        source,
        service_id=SERVICE,
        max_chars=1500,
        max_lines=200,
    )
    worker = [item for item in drafts if item.path == "main.py"]
    assert worker[0].start_line == 1
    assert worker[0].end_line == 200
    assert worker[1].start_line == 201
    assert all(item.end_line is not None and item.start_line is not None for item in worker)
    assert all((item.end_line or 0) - (item.start_line or 0) + 1 <= 200 for item in worker)
    wide_chunks = [item for item in drafts if item.path == "wide.py"]
    assert len(wide_chunks) >= 2
    assert all(len(item.text) <= 4000 for item in wide_chunks)
    assert any(item.kind == "doc" and item.text == "Короткий текст." for item in drafts)


def test_model_code_plan_rejects_long_span_and_huge_text(tmp_path: Path) -> None:
    lines = ["def worker():\n"] + [f"    value = {index}\n" for index in range(210)]
    (tmp_path / "main.py").write_text("".join(lines), encoding="utf-8")
    source = collect_chunks_input(tmp_path, repo_path="", commit_sha=COMMIT, sections=())
    end = source.symbols[0].end_line
    with pytest.raises(LlmSchema):
        build_chunk_drafts(
            {
                "doc_chunks": [],
                "code_chunks": [{"path": "main.py", "start_line": 1, "end_line": end}],
            },
            source,
            service_id=SERVICE,
            max_chars=1500,
            max_lines=200,
        )
    (tmp_path / "wide.py").write_text("a" * 2000 + "\n" + "b" * 2000 + "\n", encoding="utf-8")
    wide = ChunksInput(
        repo_path="",
        commit_sha=COMMIT,
        root=tmp_path,
        sections=(),
        symbols=(),
    )
    with pytest.raises(LlmSchema):
        build_chunk_drafts(
            {
                "doc_chunks": [],
                "code_chunks": [{"path": "wide.py", "start_line": 1, "end_line": 2}],
            },
            wide,
            service_id=SERVICE,
            max_chars=1500,
            max_lines=200,
        )
    with pytest.raises(LlmSchema):
        build_chunk_drafts(
            {
                "doc_chunks": [],
                "code_chunks": [{"path": "../wide.py", "start_line": 1, "end_line": 1}],
            },
            wide,
            service_id=SERVICE,
            max_chars=1500,
            max_lines=200,
        )


def test_non_empty_side_does_not_fill_the_other(tmp_path: Path) -> None:
    (tmp_path / "main.py").write_text("def ping():\n    return 1\n", encoding="utf-8")
    source = collect_chunks_input(
        tmp_path,
        repo_path="",
        commit_sha=COMMIT,
        sections=(ChunkSection(SECTION, "overview", "Обзор", "Текст раздела."),),
    )
    only_code = build_chunk_drafts(
        {"doc_chunks": [], "code_chunks": [{"path": "main.py", "start_line": 1, "end_line": 2}]},
        source,
        service_id=SERVICE,
        max_chars=1500,
        max_lines=200,
    )
    assert [item.kind for item in only_code] == ["code"]
    only_doc = build_chunk_drafts(
        {
            "doc_chunks": [{"section_slug": "overview", "start_char": 0, "end_char": 5}],
            "code_chunks": [],
        },
        source,
        service_id=SERVICE,
        max_chars=1500,
        max_lines=200,
    )
    assert [item.kind for item in only_doc] == ["doc"]
    assert only_doc[0].text == "Текст"


def test_user_message_hides_body_and_system_has_skill(tmp_path: Path) -> None:
    nested = tmp_path / "svc"
    nested.mkdir()
    (nested / "main.py").write_text("def ping():\n    return 1\n", encoding="utf-8")
    source = collect_chunks_input(
        tmp_path,
        repo_path="svc",
        commit_sha=COMMIT,
        sections=(ChunkSection(SECTION, "overview", "Обзор", MARKER),),
    )
    _system, user = build_chunks_messages(source, token_ceiling=100000)
    assert MARKER not in user.content
    assert "overview" in user.content
    assert "body_chars" in user.content
    assert "main.py" in user.content
    assert "Пустой план допустим" in _system.content
    assert "1500" in _system.content
    with pytest.raises(ValueError):
        collect_chunks_input(tmp_path, repo_path="../outside", commit_sha=COMMIT, sections=())


def test_execute_empty_plan_writes_chunks_without_body_in_log(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    source = _checkout(tmp_path)
    writer = MemoryWriter()
    result = _run(Script([_chat(_empty())]), MemorySteps(), writer, source)
    captured = capsys.readouterr().out
    assert result.error_code is None
    assert result.steps["chunks"].status == "succeeded"
    assert writer.calls == 1
    assert writer.chunks[0].text == MARKER
    assert MARKER not in captured
    assert SECRET not in captured
    assert "chunks_saved" in captured
    assert result.steps["chunks"].output["content"] == _empty()


def test_invalid_plan_does_not_write(tmp_path: Path) -> None:
    source = _checkout(tmp_path)
    writer = MemoryWriter()
    plan = {
        "doc_chunks": [{"section_slug": "overview", "start_char": 0, "end_char": 9999}],
        "code_chunks": [],
    }
    result = _run(Script([_chat(plan)]), MemorySteps(), writer, source)
    assert result.error_code == "LLM_SCHEMA"
    assert result.status == "failed"
    assert result.attempt == 1
    assert writer.calls == 0
    assert result.steps["chunks"].status == "failed"


def test_auth_and_transport_and_budget(tmp_path: Path) -> None:
    source = _checkout(tmp_path)
    auth = MemoryWriter()
    denied = _run(Script([_error(401)]), MemorySteps(), auth, source)
    assert denied.error_code == "LLM_AUTH"
    assert denied.attempt == 1
    assert auth.calls == 0
    transport = MemoryWriter()
    queued = _run(Script([_error(500), _error(500)]), MemorySteps(), transport, source, retries="0")
    assert queued.error_code == "LLM_TRANSPORT"
    assert queued.status == "queued"
    assert queued.attempt == 2
    assert transport.calls == 0
    budget = MemoryWriter()
    job = _job()
    job.token_usage = 1000000
    stopped = execute_chunks(job, _client(Script([_chat(_empty())])), MemorySteps(), budget, source)
    assert stopped.error_code == "TOKEN_BUDGET_EXCEEDED"
    assert budget.calls == 0
    assert "project_map" not in stopped.steps or stopped.steps.get("project_map") is None


def test_ceiling_keeps_previous_step(tmp_path: Path) -> None:
    source = _checkout(tmp_path)
    previous = StepCheckpoint(
        step_code="documentation",
        status="succeeded",
        output={"content": {"ok": True}},
        token_usage=1,
        calls=(),
        input_hash="abc",
    )
    store = MemorySteps({"documentation": previous})
    writer = MemoryWriter()
    result = _run(Script([_chat(_empty())]), store, writer, source, ceiling="2")
    assert result.error_code == "STEP_TOKEN_CEILING"
    assert result.steps["documentation"].status == "succeeded"
    assert writer.calls == 0


def test_checkpoint_reapplies_without_llm(tmp_path: Path) -> None:
    source = _checkout(tmp_path)
    client = _client(Script([]))
    messages = build_chunks_messages(
        source, token_ceiling=client.settings.step_token_ceiling_chunks
    )
    digest = canonical_input_hash(commit_sha=COMMIT, schema_name="chunks", messages=messages)
    saved = StepCheckpoint(
        step_code="chunks",
        status="succeeded",
        output={"usage_estimated": False, "content": _empty(), "tokens": 3},
        token_usage=3,
        calls=(),
        input_hash=digest,
    )
    store = MemorySteps({"chunks": saved})
    script = Script([])
    writer = MemoryWriter()
    result = execute_chunks(_job(), _client(script), store, writer, source, clock=Clock())
    assert script.requests == []
    assert writer.calls == 1
    assert writer.chunks[0].text == MARKER
    assert result.token_usage == 0


def _doc_source(body: str) -> ChunksInput:
    return ChunksInput(
        repo_path="",
        commit_sha=COMMIT,
        root=Path("."),
        sections=(ChunkSection(SECTION, "overview", "Обзор", body),),
        symbols=(),
    )


def _doc_drafts(body: str, *, max_chars: int = 1500) -> tuple[ChunkDraft, ...]:
    return build_chunk_drafts(
        {"doc_chunks": [], "code_chunks": []},
        _doc_source(body),
        service_id=SERVICE,
        max_chars=max_chars,
        max_lines=200,
    )


def _code_drafts(tmp_path: Path, text: str) -> tuple[ChunkDraft, ...]:
    (tmp_path / "main.py").write_text(text, encoding="utf-8")
    source = ChunksInput(repo_path="", commit_sha=COMMIT, root=tmp_path, sections=(), symbols=())
    return build_chunk_drafts(
        {"doc_chunks": [], "code_chunks": [{"path": "main.py", "start_line": 1, "end_line": 2}]},
        source,
        service_id=SERVICE,
        max_chars=1500,
        max_lines=200,
    )


def _checkout(tmp_path: Path) -> ChunksInput:
    nested = tmp_path / "svc"
    nested.mkdir()
    return collect_chunks_input(
        tmp_path,
        repo_path="svc",
        commit_sha=COMMIT,
        sections=(ChunkSection(SECTION, "overview", "Обзор", MARKER),),
    )


def _job() -> JobCheckpoint:
    return JobCheckpoint(job_id=str(uuid4()), service_id=SERVICE, status="running", attempt=1)


def _client(script: Script, *, ceiling: str = "100000", retries: str = "0") -> LlmClient:
    settings = load_settings(
        {
            "DAAS_ANALYZER_DATABASE_URL": (
                "postgres://daas_analyzer:change-me@postgres:5432/daas?sslmode=disable"
            ),
            "DAAS_RABBITMQ_URL": "amqp://daas:change-me@rabbitmq:5672/",
            "DAAS_LLM_PROVIDER": "mock",
            "DAAS_LLM_API_KEY": SECRET,
            "DAAS_LLM_MAX_RETRIES": retries,
            "DAAS_STEP_TOKEN_CEILING_CHUNKS": ceiling,
        }
    )
    return LlmClient(
        settings,
        transport=httpx.MockTransport(script),
        rng=lambda: 0.0,
        sleep=lambda _seconds: None,
    )


def _run(
    script: Script,
    store: MemorySteps,
    writer: MemoryWriter,
    source: ChunksInput,
    *,
    ceiling: str = "100000",
    retries: str = "0",
) -> JobCheckpoint:
    return execute_chunks(
        _job(),
        _client(script, ceiling=ceiling, retries=retries),
        store,
        writer,
        source,
        clock=Clock(),
        trace_id="trace-chunks",
    )


def _chat(document: Mapping[str, Any]) -> httpx.Response:
    return httpx.Response(
        200,
        json={
            "choices": [{"message": {"role": "assistant", "content": json.dumps(document)}}],
            "usage": {"prompt_tokens": 1, "completion_tokens": 2, "total_tokens": 3},
        },
    )


def _error(status: int) -> httpx.Response:
    return httpx.Response(status, json={"error": {"message": "fail"}})


def _empty() -> dict[str, Any]:
    return {"doc_chunks": [], "code_chunks": []}
