"""Шаг documentation в PostgreSQL. Модель заменена скриптом HTTP."""

from __future__ import annotations

import asyncio
import json
import os
from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from uuid import uuid4

import asyncpg
import httpx
import pytest

from daas_analyzer.config import load_settings
from daas_analyzer.db.repo import DatabaseUnreachable, DocumentationRepository, JobStepRepository
from daas_analyzer.domain.models import DocumentationSnapshot, JobCheckpoint, StepCheckpoint
from daas_analyzer.llm.client import LlmClient
from daas_analyzer.log import configure_logging
from daas_analyzer.pipelines.steps.documentation import (
    collect_documentation_input,
    execute_documentation,
)
from daas_analyzer.pipelines.steps.integrations import IntegrationRequest
from daas_analyzer.pipelines.update import run_update

SCHEMA = "t_an_011"
COMMIT = "e" * 40
OTHER = "f" * 40
USAGE = {"prompt_tokens": 1, "completion_tokens": 2, "total_tokens": 3}


def database_url() -> str:
    return os.environ.get(
        "DAAS_TEST_DATABASE_URL",
        "postgresql://daas:change-me@127.0.0.1:5432/daas",
    )


@dataclass(frozen=True)
class Seed:
    org_id: str
    tenant_id: str
    service_id: str
    job_id: str


@pytest.fixture(autouse=True)
def _bind_logs() -> None:
    configure_logging("info")


@pytest.fixture(scope="session")
def docs_dsn() -> str:
    dsn = database_url()
    asyncio.run(_ensure_schema(dsn))
    return dsn


@pytest.fixture
def seed(docs_dsn: str) -> Iterator[Seed]:
    created = asyncio.run(_seed(docs_dsn))
    try:
        yield created
    finally:
        asyncio.run(_cleanup(docs_dsn, created))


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


def _client(script: Script, **env: str) -> LlmClient:
    data = {
        "DAAS_ANALYZER_DATABASE_URL": (
            "postgres://daas_analyzer:change-me@postgres:5432/daas?sslmode=disable"
        ),
        "DAAS_RABBITMQ_URL": "amqp://daas:change-me@rabbitmq:5672/",
        "DAAS_LLM_PROVIDER": "mock",
        "DAAS_LLM_MAX_RETRIES": "0",
    }
    data.update(env)
    return LlmClient(
        load_settings(data),
        transport=httpx.MockTransport(script),
        rng=lambda: 0.0,
        sleep=lambda _seconds: None,
    )


def _chat(document: Mapping[str, Any], usage: Mapping[str, int] | None = None) -> httpx.Response:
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
        "usage": dict(usage or USAGE),
    }
    return httpx.Response(200, json=body)


def _prose(cyrillic: int, latin: int, fence: str) -> str:
    return ("я" * cyrillic) + ("x" * latin) + "\n```python\n" + fence + "\n```\n"


def _section(
    body: str,
    *,
    slug: str = "overview",
    end: int = 1,
    path: str = "README.md",
    position: int = 0,
) -> dict[str, Any]:
    return {
        "slug": slug,
        "title": "Обзор",
        "parent_slug": None,
        "position": position,
        "body_md": body,
        "source_refs": [{"path": path, "start_line": 1, "end_line": end}],
    }


def _doc(
    body: str,
    *,
    slug: str = "overview",
    end: int = 1,
    path: str = "README.md",
    position: int = 0,
) -> dict[str, Any]:
    return {"sections": [_section(body, slug=slug, end=end, path=path, position=position)]}


def _edit(body: str, *, end: int) -> dict[str, Any]:
    return {
        "sections": [
            {
                "slug": "overview",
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
        project_map={"description_ru": "Сервис."},
        modules={"modules": []},
        operations=[],
        integrations={"integrations": []},
    )


def _job(seed: Seed, **overrides: object) -> JobCheckpoint:
    job = JobCheckpoint(job_id=seed.job_id, service_id=seed.service_id, status="running", attempt=1)
    for key, value in overrides.items():
        setattr(job, key, value)
    return job


def _execute(
    dsn: str,
    seed: Seed,
    script: Script,
    root: Path,
    payload: Mapping[str, Any],
    *,
    commit_sha: str = COMMIT,
    change_source: str = "init",
    job: JobCheckpoint | None = None,
    env: Mapping[str, str] | None = None,
) -> JobCheckpoint:
    if not script.items:
        script.items.append(_chat(payload))
    return execute_documentation(
        job or _job(seed),
        _client(script, **dict(env or {})),
        JobStepRepository(dsn, schema=SCHEMA),
        DocumentationRepository(dsn, schema=SCHEMA),
        _source(root, commit_sha=commit_sha),
        change_source=change_source,
        fixture_key="checkout",
    )


def _request(seed: Seed) -> IntegrationRequest:
    return IntegrationRequest(
        tenant_id=seed.tenant_id,
        service_id=seed.service_id,
        service_name="checkout",
        commit_sha=COMMIT,
    )


def test_ac_analyzer_004_db_ratio_writes_only_allowed_sections(
    docs_dsn: str, seed: Seed, tmp_path: Path
) -> None:
    _readme(tmp_path, text="case-low\n")
    low = _execute(
        docs_dsn,
        seed,
        Script([_chat(_doc(_prose(4, 16, "я" * 40)))]),
        tmp_path,
        {},
    )
    assert low.error_code == "RUSSIAN_RATIO"
    assert low.attempt == 1
    assert low.status == "failed"
    assert _sections(docs_dsn, seed.service_id) == []

    _readme(tmp_path, text="case-short\n")
    short_body = _prose(4, 15, "x" * 40)
    short = _execute(
        docs_dsn,
        seed,
        Script([_chat(_doc(short_body))]),
        tmp_path,
        {},
    )
    assert short.error_code is None
    assert _sections(docs_dsn, seed.service_id) == [
        {"slug": "overview", "body_md": short_body, "source": "init"}
    ]

    _readme(tmp_path, text="case-half\n")
    half_body = _prose(10, 10, "x" * 40)
    half = _execute(
        docs_dsn,
        seed,
        Script([_chat(_doc(half_body))]),
        tmp_path,
        {},
    )
    assert half.error_code is None
    assert _sections(docs_dsn, seed.service_id)[0]["body_md"] == half_body
    assert _sections(docs_dsn, seed.service_id)[0]["source"] == "init"


def test_ac_analyzer_005_db_missing_file_rolls_back(
    docs_dsn: str, seed: Seed, tmp_path: Path
) -> None:
    _readme(tmp_path, text="keep\n")
    original = "старый текст раздела документации остаётся"
    asyncio.run(_insert_section(docs_dsn, seed, "overview", original, position=4))
    chunk_id = str(uuid4())
    asyncio.run(_insert_chunk(docs_dsn, seed, "overview", chunk_id, "chunk-keep"))
    result = _execute(
        docs_dsn,
        seed,
        Script([_chat(_doc(_prose(10, 10, "x"), path="missing.go"))]),
        tmp_path,
        {},
    )
    assert result.error_code == "SOURCE_REF_MISSING"
    assert result.status == "failed"
    assert result.attempt == 1
    rows = _sections(docs_dsn, seed.service_id)
    assert rows == [{"slug": "overview", "body_md": original, "source": None}]
    assert _chunks(docs_dsn, seed.service_id) == [{"id": chunk_id, "text": "chunk-keep"}]
    step = _step(docs_dsn, seed.job_id, "documentation")
    assert step is not None
    assert step["status"] == "failed"
    assert step["error_code"] == "SOURCE_REF_MISSING"


def test_ac_analyzer_006_db_budget_keeps_last_step(
    docs_dsn: str, seed: Seed, tmp_path: Path
) -> None:
    _readme(tmp_path)
    store = JobStepRepository(docs_dsn, schema=SCHEMA)
    store.save(
        seed.job_id,
        seed.service_id,
        StepCheckpoint(
            step_code="integrations",
            status="succeeded",
            output={"content": {"marker": "keep-integrations"}},
            token_usage=1_000_000,
            calls=(),
            input_hash="a" * 64,
        ),
    )
    before = _step(docs_dsn, seed.job_id, "integrations")
    script = Script([])
    result = _execute(
        docs_dsn,
        seed,
        script,
        tmp_path,
        _doc(_prose(10, 10, "x")),
        job=_job(seed, token_usage=1_000_000),
    )
    assert result.error_code == "TOKEN_BUDGET_EXCEEDED"
    assert result.attempt == 1
    assert script.requests == []
    assert _step(docs_dsn, seed.job_id, "integrations") == before
    assert _step(docs_dsn, seed.job_id, "documentation") is None
    assert _sections(docs_dsn, seed.service_id) == []
    kept = result.steps["integrations"]
    assert kept.status == "succeeded"
    assert kept.token_usage == 1_000_000


def test_ac_analyzer_029_db_line_and_length(docs_dsn: str, seed: Seed, tmp_path: Path) -> None:
    _readme(tmp_path, lines=3)
    original = "прежний обзор сервиса остаётся на месте"
    asyncio.run(_insert_section(docs_dsn, seed, "overview", original, position=4))
    asyncio.run(
        _insert_section(docs_dsn, seed, "neighbor", "соседний раздел не меняется", position=1)
    )
    triage = {
        "class": "local",
        "reason_ru": "Строки.",
        "affected_sections": ["overview"],
    }
    far = run_update(
        _job(seed),
        _client(Script([_chat(_edit(_prose(10, 10, "x"), end=4))])),
        triage,
        sections={"overview": original},
        request=_request(seed),
        checkout=tmp_path,
        documents=DocumentationRepository(docs_dsn, schema=SCHEMA),
    )
    assert far.error_code == "LLM_SCHEMA"
    assert far.attempt == 1
    assert _body(docs_dsn, seed.service_id, "overview") == original
    assert _position(docs_dsn, seed.service_id, "overview") == 4

    long_body = "я" * 20001
    length = run_update(
        _job(seed),
        _client(Script([_chat(_edit(long_body, end=1)), _chat(_edit(long_body, end=1))])),
        triage,
        sections={"overview": original},
        request=_request(seed),
        checkout=tmp_path,
        documents=DocumentationRepository(docs_dsn, schema=SCHEMA),
    )
    assert length.error_code == "LLM_SCHEMA"
    assert _body(docs_dsn, seed.service_id, "overview") == original
    assert _body(docs_dsn, seed.service_id, "neighbor") == "соседний раздел не меняется"

    exact = "я" * 20000
    done = run_update(
        _job(seed),
        _client(Script([_chat(_edit(exact, end=3))])),
        triage,
        sections={"overview": original, "neighbor": "соседний раздел не меняется"},
        request=_request(seed),
        checkout=tmp_path,
        documents=DocumentationRepository(docs_dsn, schema=SCHEMA),
    )
    assert done.error_code is None
    assert _body(docs_dsn, seed.service_id, "overview") == exact
    assert _position(docs_dsn, seed.service_id, "overview") == 4
    assert _body(docs_dsn, seed.service_id, "neighbor") == "соседний раздел не меняется"
    refs = _refs(docs_dsn, seed.service_id, "overview")
    assert refs == [{"path": "README.md", "start_line": 1, "end_line": 3}]
    assert _latest_source(docs_dsn, seed.service_id, "overview") == "update"


def test_ac_analyzer_035_db_reanalyze_deletes_missing_section_and_chunks(
    docs_dsn: str, seed: Seed, tmp_path: Path
) -> None:
    _readme(tmp_path, text="reanalyze\n")
    asyncio.run(_insert_section(docs_dsn, seed, "old", "прежний раздел old", position=2))
    asyncio.run(_insert_section(docs_dsn, seed, "overview", "прежний обзор", position=0))
    old_chunk = str(uuid4())
    kept_chunk = str(uuid4())
    asyncio.run(_insert_chunk(docs_dsn, seed, "old", old_chunk, "chunk-old"))
    asyncio.run(_insert_chunk(docs_dsn, seed, "overview", kept_chunk, "chunk-overview"))
    body = _prose(12, 8, "x")
    result = _execute(
        docs_dsn,
        seed,
        Script([_chat(_doc(body))]),
        tmp_path,
        {},
        change_source="reanalyze",
        commit_sha=OTHER,
    )
    assert result.error_code is None
    slugs = [row["slug"] for row in _sections(docs_dsn, seed.service_id)]
    assert slugs == ["overview"]
    assert _body(docs_dsn, seed.service_id, "overview") == body
    assert _latest_source(docs_dsn, seed.service_id, "overview") == "reanalyze"
    chunks = _chunks(docs_dsn, seed.service_id)
    assert chunks == [{"id": kept_chunk, "text": "chunk-overview"}]
    assert _refs(docs_dsn, seed.service_id, "overview") == [
        {"path": "README.md", "start_line": 1, "end_line": 1}
    ]


def test_init_keeps_section_missing_from_the_answer(
    docs_dsn: str, seed: Seed, tmp_path: Path
) -> None:
    _readme(tmp_path, text="init-keep\n")
    asyncio.run(_insert_section(docs_dsn, seed, "old", "раздел old остаётся", position=3))
    old_chunk = str(uuid4())
    asyncio.run(_insert_chunk(docs_dsn, seed, "old", old_chunk, "chunk-old"))
    result = _execute(
        docs_dsn,
        seed,
        Script([_chat(_doc(_prose(10, 10, "x")))]),
        tmp_path,
        {},
    )
    assert result.error_code is None
    slugs = {row["slug"] for row in _sections(docs_dsn, seed.service_id)}
    assert slugs == {"old", "overview"}
    assert _chunks(docs_dsn, seed.service_id) == [{"id": old_chunk, "text": "chunk-old"}]


def test_checkpoint_skips_llm_and_does_not_duplicate_version(
    docs_dsn: str, seed: Seed, tmp_path: Path
) -> None:
    _readme(tmp_path, text="same-input\n")
    body = _prose(10, 10, "x")
    first = _execute(docs_dsn, seed, Script([_chat(_doc(body, position=2))]), tmp_path, {})
    assert first.error_code is None
    assert _count_versions(docs_dsn, seed.service_id, "overview") == 1
    second_script = Script([])
    second = _execute(docs_dsn, seed, second_script, tmp_path, _doc(body))
    assert second.error_code is None
    assert second_script.requests == []
    assert _count_versions(docs_dsn, seed.service_id, "overview") == 1
    assert _refs(docs_dsn, seed.service_id, "overview") == [
        {"path": "README.md", "start_line": 1, "end_line": 1}
    ]
    assert _position(docs_dsn, seed.service_id, "overview") == 2
    step = _step(docs_dsn, seed.job_id, "documentation")
    assert step is not None
    assert step["status"] == "succeeded"
    assert step["input_hash"]


def test_ceiling_does_not_write_sections(docs_dsn: str, seed: Seed, tmp_path: Path) -> None:
    _readme(tmp_path, text="ceiling\n")
    result = _execute(
        docs_dsn,
        seed,
        Script(
            [
                _chat(
                    _doc(_prose(10, 10, "x")),
                    {"prompt_tokens": 1, "completion_tokens": 3, "total_tokens": 4},
                )
            ]
        ),
        tmp_path,
        {},
        env={"DAAS_STEP_TOKEN_CEILING_DOCUMENTATION": "3"},
    )
    assert result.error_code == "STEP_TOKEN_CEILING"
    assert result.attempt == 1
    assert _sections(docs_dsn, seed.service_id) == []


def test_documentation_repository_hides_dsn() -> None:
    repo = DocumentationRepository("postgresql://daas:change-me@127.0.0.1:1/daas")
    with pytest.raises(DatabaseUnreachable) as error:
        repo.apply(
            DocumentationSnapshot(
                service_id="00000000-0000-4000-8000-0000000000bb",
                commit_sha=COMMIT,
                source="init",
                sections=(),
                delete_missing=False,
                replace_layout=True,
            )
        )
    assert "change-me" not in str(error.value)
    assert "127.0.0.1" not in str(error.value)


def _sections(dsn: str, service_id: str) -> list[dict[str, Any]]:
    return asyncio.run(
        _fetch(
            dsn,
            f"""
            SELECT section.slug, section.body_md, version.source::text AS source
            FROM {SCHEMA}.doc_section AS section
            LEFT JOIN LATERAL (
              SELECT source FROM {SCHEMA}.doc_section_version
              WHERE section_id = section.id
              ORDER BY created_at DESC, id DESC
              LIMIT 1
            ) AS version ON true
            WHERE section.service_id = $1::uuid
            ORDER BY section.slug
            """,
            service_id,
        )
    )


def _body(dsn: str, service_id: str, slug: str) -> str:
    rows = asyncio.run(
        _fetch(
            dsn,
            f"""
            SELECT body_md FROM {SCHEMA}.doc_section
            WHERE service_id = $1::uuid AND slug = $2
            """,
            service_id,
            slug,
        )
    )
    assert len(rows) == 1
    return str(rows[0]["body_md"])


def _position(dsn: str, service_id: str, slug: str) -> int:
    rows = asyncio.run(
        _fetch(
            dsn,
            f"""
            SELECT position FROM {SCHEMA}.doc_section
            WHERE service_id = $1::uuid AND slug = $2
            """,
            service_id,
            slug,
        )
    )
    return int(rows[0]["position"])


def _refs(dsn: str, service_id: str, slug: str) -> list[dict[str, Any]]:
    return asyncio.run(
        _fetch(
            dsn,
            f"""
            SELECT ref.path, ref.start_line, ref.end_line
            FROM {SCHEMA}.source_ref AS ref
            JOIN {SCHEMA}.doc_section AS section ON section.id = ref.section_id
            WHERE section.service_id = $1::uuid AND section.slug = $2
            ORDER BY ref.path, ref.start_line
            """,
            service_id,
            slug,
        )
    )


def _chunks(dsn: str, service_id: str) -> list[dict[str, Any]]:
    return asyncio.run(
        _fetch(
            dsn,
            f"""
            SELECT id::text AS id, text
            FROM {SCHEMA}.doc_chunk
            WHERE service_id = $1::uuid
            ORDER BY text
            """,
            service_id,
        )
    )


def _latest_source(dsn: str, service_id: str, slug: str) -> str:
    rows = asyncio.run(
        _fetch(
            dsn,
            f"""
            SELECT source::text AS source
            FROM {SCHEMA}.doc_section_version
            WHERE service_id = $1::uuid AND slug = $2
            ORDER BY created_at DESC, id DESC
            LIMIT 1
            """,
            service_id,
            slug,
        )
    )
    return str(rows[0]["source"])


def _count_versions(dsn: str, service_id: str, slug: str) -> int:
    rows = asyncio.run(
        _fetch(
            dsn,
            f"""
            SELECT count(*) AS count
            FROM {SCHEMA}.doc_section_version
            WHERE service_id = $1::uuid AND slug = $2
            """,
            service_id,
            slug,
        )
    )
    return int(rows[0]["count"])


def _step(dsn: str, job_id: str, step_code: str) -> dict[str, Any] | None:
    rows = asyncio.run(
        _fetch(
            dsn,
            f"""
            SELECT status::text AS status, input_hash, token_usage,
                   error_code, output::text AS output
            FROM {SCHEMA}.job_step
            WHERE job_id = $1::uuid AND step_code = $2::{SCHEMA}.step_code
            """,
            job_id,
            step_code,
        )
    )
    if not rows:
        return None
    return rows[0]


async def _insert_section(
    dsn: str,
    seed: Seed,
    slug: str,
    body: str,
    *,
    position: int,
) -> None:
    connection = await asyncpg.connect(dsn)
    try:
        await connection.execute(
            f"""
            INSERT INTO {SCHEMA}.doc_section (
              service_id, slug, title, body_md, body_hash, commit_sha, position
            )
            VALUES ($1::uuid, $2, $3, $4, $5, $6, $7)
            """,
            seed.service_id,
            slug,
            "Заголовок",
            body,
            "ab" * 32,
            COMMIT,
            position,
        )
    finally:
        await connection.close()


async def _insert_chunk(dsn: str, seed: Seed, slug: str, chunk_id: str, text: str) -> None:
    connection = await asyncpg.connect(dsn)
    try:
        await connection.execute(
            f"""
            INSERT INTO {SCHEMA}.doc_chunk (id, service_id, section_id, text)
            SELECT $1::uuid, $2::uuid, id, $4
            FROM {SCHEMA}.doc_section
            WHERE service_id = $2::uuid AND slug = $3
            """,
            chunk_id,
            seed.service_id,
            slug,
            text,
        )
    finally:
        await connection.close()


async def _ensure_schema(dsn: str) -> None:
    connection = await asyncpg.connect(dsn)
    try:
        await connection.execute(f"DROP SCHEMA IF EXISTS {SCHEMA} CASCADE")
        await connection.execute(f"CREATE SCHEMA {SCHEMA}")
        enums = {
            "step_status": ("pending", "running", "succeeded", "failed", "skipped"),
            "step_code": (
                "project_map",
                "modules",
                "api",
                "integrations",
                "documentation",
                "chunks",
            ),
            "doc_change_source": ("init", "update", "reanalyze", "diagnose"),
        }
        for name, values in enums.items():
            labels = ", ".join(f"'{value}'" for value in values)
            await connection.execute(f"CREATE TYPE {SCHEMA}.{name} AS ENUM ({labels})")
        statements = [
            f"""
            CREATE TABLE {SCHEMA}.organization (
              id uuid PRIMARY KEY,
              slug text NOT NULL UNIQUE,
              name text NOT NULL
            )
            """,
            f"""
            CREATE TABLE {SCHEMA}.tenant (
              id uuid PRIMARY KEY,
              org_id uuid NOT NULL REFERENCES {SCHEMA}.organization (id),
              name text NOT NULL
            )
            """,
            f"""
            CREATE TABLE {SCHEMA}.service (
              id uuid PRIMARY KEY,
              tenant_id uuid NOT NULL REFERENCES {SCHEMA}.tenant (id),
              name text NOT NULL
            )
            """,
            f"""
            CREATE TABLE {SCHEMA}.job (
              id uuid PRIMARY KEY,
              service_id uuid NOT NULL REFERENCES {SCHEMA}.service (id) ON DELETE CASCADE,
              kind text NOT NULL,
              status text NOT NULL,
              attempt integer NOT NULL DEFAULT 1
            )
            """,
            f"""
            CREATE TABLE {SCHEMA}.job_step (
              id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
              job_id uuid NOT NULL REFERENCES {SCHEMA}.job (id) ON DELETE CASCADE,
              service_id uuid NOT NULL REFERENCES {SCHEMA}.service (id) ON DELETE CASCADE,
              step_code {SCHEMA}.step_code NOT NULL,
              status {SCHEMA}.step_status NOT NULL DEFAULT 'pending',
              input_hash text,
              output jsonb,
              error_code text,
              error_message text,
              token_usage integer NOT NULL DEFAULT 0,
              started_at timestamptz,
              finished_at timestamptz,
              UNIQUE (job_id, step_code)
            )
            """,
            f"""
            CREATE TABLE {SCHEMA}.doc_section (
              id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
              service_id uuid NOT NULL REFERENCES {SCHEMA}.service (id) ON DELETE CASCADE,
              slug text NOT NULL,
              title text NOT NULL,
              body_md text NOT NULL,
              body_hash text NOT NULL,
              commit_sha text,
              parent_slug text,
              position integer NOT NULL DEFAULT 0,
              UNIQUE (service_id, slug),
              CONSTRAINT doc_section_body_len_chk CHECK (char_length(body_md) <= 20000),
              CONSTRAINT doc_section_hash_chk CHECK (body_hash ~ '^[0-9a-f]{{64}}$')
            )
            """,
            f"""
            CREATE TABLE {SCHEMA}.doc_section_version (
              id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
              section_id uuid NOT NULL REFERENCES {SCHEMA}.doc_section (id) ON DELETE CASCADE,
              service_id uuid NOT NULL REFERENCES {SCHEMA}.service (id) ON DELETE CASCADE,
              slug text NOT NULL,
              title text NOT NULL,
              body_md text NOT NULL,
              body_hash text NOT NULL,
              commit_sha text,
              source {SCHEMA}.doc_change_source NOT NULL,
              created_at timestamptz NOT NULL DEFAULT now()
            )
            """,
            f"""
            CREATE TABLE {SCHEMA}.source_ref (
              id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
              section_id uuid NOT NULL REFERENCES {SCHEMA}.doc_section (id) ON DELETE CASCADE,
              path text NOT NULL,
              start_line integer NOT NULL,
              end_line integer NOT NULL,
              CONSTRAINT source_ref_lines_chk CHECK (start_line >= 1 AND end_line >= start_line)
            )
            """,
            f"""
            CREATE TABLE {SCHEMA}.doc_chunk (
              id uuid PRIMARY KEY,
              service_id uuid NOT NULL REFERENCES {SCHEMA}.service (id) ON DELETE CASCADE,
              section_id uuid REFERENCES {SCHEMA}.doc_section (id) ON DELETE CASCADE,
              text text NOT NULL
            )
            """,
        ]
        for statement in statements:
            await connection.execute(statement)
    finally:
        await connection.close()


async def _seed(dsn: str) -> Seed:
    created = Seed(str(uuid4()), str(uuid4()), str(uuid4()), str(uuid4()))
    slug = created.org_id.replace("-", "")[:12]
    connection = await asyncpg.connect(dsn)
    try:
        await connection.execute(
            f"INSERT INTO {SCHEMA}.organization (id, slug, name) VALUES ($1::uuid, $2, 'org')",
            created.org_id,
            slug,
        )
        await connection.execute(
            f"INSERT INTO {SCHEMA}.tenant (id, org_id, name) VALUES ($1::uuid, $2::uuid, 'shop')",
            created.tenant_id,
            created.org_id,
        )
        await connection.execute(
            f"""
            INSERT INTO {SCHEMA}.service (id, tenant_id, name)
            VALUES ($1::uuid, $2::uuid, 'checkout')
            """,
            created.service_id,
            created.tenant_id,
        )
        await connection.execute(
            f"""
            INSERT INTO {SCHEMA}.job (id, service_id, kind, status)
            VALUES ($1::uuid, $2::uuid, 'init', 'running')
            """,
            created.job_id,
            created.service_id,
        )
    finally:
        await connection.close()
    return created


async def _cleanup(dsn: str, created: Seed) -> None:
    connection = await asyncpg.connect(dsn)
    try:
        await connection.execute(
            f"DELETE FROM {SCHEMA}.service WHERE id = $1::uuid",
            created.service_id,
        )
        await connection.execute(
            f"DELETE FROM {SCHEMA}.tenant WHERE id = $1::uuid", created.tenant_id
        )
        await connection.execute(
            f"DELETE FROM {SCHEMA}.organization WHERE id = $1::uuid",
            created.org_id,
        )
    finally:
        await connection.close()


async def _fetch(dsn: str, sql: str, *args: object) -> list[dict[str, Any]]:
    connection = await asyncpg.connect(dsn)
    try:
        rows = await connection.fetch(sql, *args)
    finally:
        await connection.close()
    return [dict(row) for row in rows]
