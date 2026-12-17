"""Шаг triage в PostgreSQL: sha, текст разделов и outbox."""

from __future__ import annotations

import asyncio
import json
import os
from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass
from typing import Any
from uuid import uuid4

import asyncpg
import httpx
import pytest

from daas_analyzer.config import load_settings
from daas_analyzer.db.repo import DocumentationRepository
from daas_analyzer.domain.errors import AnalyzerError
from daas_analyzer.domain.models import JobCheckpoint
from daas_analyzer.llm.client import LlmClient
from daas_analyzer.log import configure_logging
from daas_analyzer.pipelines.steps.integrations import IntegrationRequest
from daas_analyzer.pipelines.steps.triage import ChangedFile, run_triage

SCHEMA = "t_an_014"
HEAD = "c" * 40
BASE = "b" * 40
NEIGHBOR = "NEIGHBOR-SECTION-MARKER"
SECRET = "super-secret-token"
BODY = "Обзор сервиса checkout."
FAST_MODEL = "openai/gpt-fast-test"
ANALYSIS_MODEL = "anthropic/analysis-test"
FALLBACK_MODEL = "deepseek/fallback-test"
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
def triage_dsn() -> str:
    dsn = database_url()
    asyncio.run(_ensure_schema(dsn))
    return dsn


@pytest.fixture
def seed(triage_dsn: str) -> Iterator[Seed]:
    created = asyncio.run(_seed(triage_dsn))
    try:
        yield created
    finally:
        asyncio.run(_cleanup(triage_dsn, created))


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


def _client(script: Script) -> LlmClient:
    settings = load_settings(
        {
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
    )
    return LlmClient(
        settings,
        transport=httpx.MockTransport(script),
        rng=lambda: 0.0,
        sleep=lambda _seconds: None,
    )


def _chat(content: str) -> httpx.Response:
    return httpx.Response(
        200,
        json={
            "id": "chatcmpl-test",
            "object": "chat.completion",
            "choices": [
                {
                    "index": 0,
                    "message": {"role": "assistant", "content": content},
                    "finish_reason": "stop",
                }
            ],
            "usage": dict(USAGE),
        },
    )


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


def _run(script: Script, created: Seed, dsn: str, payload: Mapping[str, Any]) -> JobCheckpoint:
    return run_triage(
        JobCheckpoint(
            job_id=created.job_id,
            service_id=created.service_id,
            status="running",
            attempt=1,
        ),
        _client(script),
        [ChangedFile(path="internal/order.go", status="modified", diff=f"TOKEN={SECRET}\n")],
        sections={"overview": BODY, "other": NEIGHBOR},
        request=IntegrationRequest(
            tenant_id=created.tenant_id,
            service_id=created.service_id,
            service_name="checkout",
            commit_sha=HEAD,
        ),
        head=DocumentationRepository(dsn, schema=SCHEMA),
    )


def test_ac_analyzer_009_db_cosmetic_keeps_text_and_moves_sha(triage_dsn: str, seed: Seed) -> None:
    payload = {
        "class": "cosmetic",
        "reason_ru": "Поправлены комментарии.",
        "affected_sections": [],
    }
    script = Script([_chat(_dump(payload))])
    job = _run(script, seed, triage_dsn, payload)
    assert job.error_code is None
    assert job.triage_class == "cosmetic"
    assert _schema_names(script.requests) == ["triage"]
    assert SECRET not in _user_text(script.requests[0])
    rows = asyncio.run(_sections(triage_dsn, seed.service_id))
    assert {row["slug"]: row["body_md"] for row in rows} == {
        "overview": BODY,
        "other": NEIGHBOR,
    }
    assert asyncio.run(_sha(triage_dsn, seed.service_id)) == HEAD
    assert asyncio.run(_count(triage_dsn, "doc_section_version", seed.service_id)) == 0
    assert asyncio.run(_index_outbox(triage_dsn, seed.service_id)) == 0
    assert asyncio.run(_count(triage_dsn, "outbox", seed.service_id)) == 0


def test_db_local_passes_affected_sections_and_keeps_rows(triage_dsn: str, seed: Seed) -> None:
    triage = {
        "class": "local",
        "reason_ru": "Изменилось тело обработчика.",
        "affected_sections": ["overview"],
    }
    edit = {
        "sections": [
            {
                "slug": "overview",
                "title": "Раздел",
                "body_md": "Текст раздела overview.",
                "source_refs": [{"path": "README.md", "start_line": 1, "end_line": 2}],
            }
        ]
    }
    script = Script([_chat(_dump(triage)), _chat(_dump(edit))])
    job = _run(script, seed, triage_dsn, triage)
    assert job.error_code is None
    assert job.triage_class == "local"
    assert job.affected_sections == ("overview",)
    assert _schema_names(script.requests) == ["triage", "minimal_edit"]
    edit_text = _user_text(script.requests[1])
    assert "overview" in edit_text
    assert BODY in edit_text
    assert NEIGHBOR not in edit_text
    rows = asyncio.run(_sections(triage_dsn, seed.service_id))
    assert {row["slug"]: row["body_md"] for row in rows} == {
        "overview": BODY,
        "other": NEIGHBOR,
    }
    assert asyncio.run(_sha(triage_dsn, seed.service_id)) == BASE
    assert asyncio.run(_index_outbox(triage_dsn, seed.service_id)) == 0


def test_db_invalid_schema_keeps_sha_and_sections(triage_dsn: str, seed: Seed) -> None:
    script = Script([_chat(_dump({"class": "unknown"})), _chat("не json")])
    job = _run(script, seed, triage_dsn, {})
    assert job.error_code == "LLM_SCHEMA"
    assert job.status == "failed"
    assert job.attempt == 1
    assert job.triage_class == ""
    rows = asyncio.run(_sections(triage_dsn, seed.service_id))
    assert {row["slug"]: row["body_md"] for row in rows} == {
        "overview": BODY,
        "other": NEIGHBOR,
    }
    assert asyncio.run(_sha(triage_dsn, seed.service_id)) == BASE
    assert asyncio.run(_index_outbox(triage_dsn, seed.service_id)) == 0
    assert _schema_names(script.requests) == ["triage", "triage"]


def test_db_missing_service_does_not_move_sha(triage_dsn: str, seed: Seed) -> None:
    repo = DocumentationRepository(triage_dsn, schema=SCHEMA)
    with pytest.raises(AnalyzerError) as caught:
        repo.advance_documented_sha(str(uuid4()), HEAD)
    assert caught.value.code == "UNHANDLED"
    assert caught.value.message == "Сервис документации не найден"
    assert asyncio.run(_sha(triage_dsn, seed.service_id)) == BASE


async def _sections(dsn: str, service_id: str) -> list[dict[str, Any]]:
    connection = await asyncpg.connect(dsn)
    try:
        rows = await connection.fetch(
            f"""
            SELECT slug, body_md
            FROM {SCHEMA}.doc_section
            WHERE service_id = $1::uuid
            ORDER BY slug
            """,
            service_id,
        )
    finally:
        await connection.close()
    return [dict(row) for row in rows]


async def _sha(dsn: str, service_id: str) -> str | None:
    connection = await asyncpg.connect(dsn)
    try:
        value = await connection.fetchval(
            f"SELECT last_documented_sha FROM {SCHEMA}.service WHERE id = $1::uuid",
            service_id,
        )
    finally:
        await connection.close()
    if value is None:
        return None
    return str(value)


async def _count(dsn: str, table: str, service_id: str) -> int:
    connection = await asyncpg.connect(dsn)
    try:
        value = await connection.fetchval(
            f"SELECT count(*) FROM {SCHEMA}.{table} WHERE service_id = $1::uuid",
            service_id,
        )
    finally:
        await connection.close()
    return int(value)


async def _index_outbox(dsn: str, service_id: str) -> int:
    connection = await asyncpg.connect(dsn)
    try:
        value = await connection.fetchval(
            f"""
            SELECT count(*)
            FROM {SCHEMA}.outbox
            WHERE service_id = $1::uuid AND routing_key = 'job.index'
            """,
            service_id,
        )
    finally:
        await connection.close()
    return int(value)


async def _ensure_schema(dsn: str) -> None:
    connection = await asyncpg.connect(dsn)
    try:
        await connection.execute(f"DROP SCHEMA IF EXISTS {SCHEMA} CASCADE")
        await connection.execute(f"CREATE SCHEMA {SCHEMA}")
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
              name text NOT NULL,
              last_documented_sha text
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
              UNIQUE (service_id, slug)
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
              source text NOT NULL
            )
            """,
            f"""
            CREATE TABLE {SCHEMA}.outbox (
              id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
              routing_key text,
              exchange text,
              sse_event text,
              payload jsonb,
              service_id uuid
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
            INSERT INTO {SCHEMA}.service (id, tenant_id, name, last_documented_sha)
            VALUES ($1::uuid, $2::uuid, 'checkout', $3)
            """,
            created.service_id,
            created.tenant_id,
            BASE,
        )
        for name, body in (("overview", BODY), ("other", NEIGHBOR)):
            await connection.execute(
                f"""
                INSERT INTO {SCHEMA}.doc_section (
                  service_id, slug, title, body_md, body_hash, commit_sha
                )
                VALUES ($1::uuid, $2, 'Заголовок', $3, $4, $5)
                """,
                created.service_id,
                name,
                body,
                "ab" * 32,
                BASE,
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
            f"DELETE FROM {SCHEMA}.tenant WHERE id = $1::uuid",
            created.tenant_id,
        )
        await connection.execute(
            f"DELETE FROM {SCHEMA}.organization WHERE id = $1::uuid",
            created.org_id,
        )
    finally:
        await connection.close()
