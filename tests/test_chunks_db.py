"""Шаг chunks и индексация в PostgreSQL. Qdrant заменен памятью."""

from __future__ import annotations

import asyncio
import json
import os
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from uuid import uuid4

import asyncpg
import httpx
import pytest

from daas_analyzer.config import load_settings
from daas_analyzer.db.repo import ChunkRepository, JobStepRepository
from daas_analyzer.domain.chunk_id import chunk_point_id, content_hash
from daas_analyzer.domain.errors import IndexAliasMoved
from daas_analyzer.domain.models import IndexMessage, JobCheckpoint
from daas_analyzer.indexing.qdrant import execute_index
from daas_analyzer.llm.client import LlmClient
from daas_analyzer.log import configure_logging
from daas_analyzer.pipelines.steps.chunks import (
    ChunkSection,
    collect_chunks_input,
    execute_chunks,
)

ALIAS = "docs_active"

SCHEMA = "t_an_012"
COMMIT = "c" * 40
MARKER = "DB-CHUNK-MARKER"
SECRET = "db-llm-secret"


def database_url() -> str:
    return os.environ.get(
        "DAAS_TEST_DATABASE_URL",
        "postgresql://daas:change-me@127.0.0.1:5432/daas",
    )


class Seed:
    def __init__(self) -> None:
        self.org_id = str(uuid4())
        self.tenant_id = str(uuid4())
        self.service_id = str(uuid4())
        self.section_id = str(uuid4())
        self.job_id = str(uuid4())


@pytest.fixture(autouse=True)
def _bind_logs() -> None:
    configure_logging("info")


@pytest.fixture(scope="session")
def chunks_dsn() -> str:
    dsn = database_url()
    asyncio.run(_ensure_schema(dsn))
    return dsn


class MemoryVectors:
    def __init__(self) -> None:
        self.alias: str | None = "docs_det_v1_1024"
        self.reads = 0
        self.move_after: int | None = None
        self.collections: dict[str, dict[str, dict[str, Any]]] = {}
        self.created: list[str] = []
        self.deleted: list[str] = []
        self.switched: list[str] = []
        self.embeds_seen: list[int] = []

    def alias_target(self, alias: str) -> str | None:
        del alias
        self.reads += 1
        if self.move_after is not None and self.reads >= self.move_after:
            return "docs_moved_1024"
        return self.alias

    def create_collection(self, name: str) -> None:
        self.created.append(name)
        self.collections.setdefault(name, {})

    def delete_collection(self, name: str) -> None:
        self.deleted.append(name)
        self.collections.pop(name, None)

    def switch_alias(self, alias: str, collection: str) -> None:
        del alias
        self.switched.append(collection)
        self.alias = collection

    def fetch_payload(self, collection: str, point_id: str) -> Mapping[str, Any] | None:
        return self.collections.get(collection, {}).get(point_id)

    def upsert_point(
        self,
        collection: str,
        point_id: str,
        dense: Sequence[float],
        sparse_indices: Sequence[int],
        sparse_values: Sequence[float],
        payload: Mapping[str, Any],
    ) -> None:
        self.collections.setdefault(collection, {})[point_id] = dict(payload)
        self.embeds_seen.append(len(list(dense)))
        del sparse_indices, sparse_values

    def delete_points(self, collection: str, ids: Sequence[str]) -> None:
        bucket = self.collections.setdefault(collection, {})
        for point_id in ids:
            bucket.pop(str(point_id), None)

    def count_points(self, collection: str) -> int:
        return len(self.collections.get(collection, {}))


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


def test_ac_analyzer_013_and_index_message_roundtrip(
    chunks_dsn: str,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    seed = asyncio.run(_seed(chunks_dsn))
    source = _source(tmp_path, seed, MARKER)
    result = execute_chunks(
        _job(seed),
        _client(Script([_chat(_empty())])),
        JobStepRepository(chunks_dsn, schema=SCHEMA),
        ChunkRepository(chunks_dsn, schema=SCHEMA),
        source,
        trace_id="trace-db",
    )
    assert result.error_code is None
    rows = asyncio.run(_chunks(chunks_dsn, seed.service_id))
    docs = [row for row in rows if row["kind"] == "doc"]
    codes = [row for row in rows if row["kind"] == "code"]
    assert len(docs) == 1
    assert docs[0]["id"] == chunk_point_id("doc", seed.service_id, f"{seed.section_id}:0")
    assert docs[0]["text"] == MARKER
    assert docs[0]["content_hash"] == content_hash(MARKER)
    assert docs[0]["active"] is True
    assert len(codes) == 1
    assert codes[0]["path"] == "main.py"
    assert codes[0]["section_id"] is None
    assert codes[0]["id"] == chunk_point_id(
        "code",
        seed.service_id,
        f"main.py:{codes[0]['start_line']}:{codes[0]['end_line']}",
    )
    message = asyncio.run(_index_message(chunks_dsn, seed.service_id))
    assert message["embedding_source"] == "det_v1"
    assert message["full_rebuild"] is False
    assert message["trace_id"] == "trace-db"
    assert {item["chunk_id"] for item in message["upserts"]} == {docs[0]["id"], codes[0]["id"]}
    assert message["deletes"] == []
    vectors = MemoryVectors()
    vectors.alias = None
    outcome = execute_index(
        _parsed(message),
        _client(Script([])),
        ChunkRepository(chunks_dsn, schema=SCHEMA),
        vectors,
        alias=ALIAS,
    )
    assert outcome.upserted == 2
    point = vectors.collections[outcome.collection][docs[0]["id"]]
    assert point["text"] == MARKER
    assert point["service_name"] == "checkout"
    assert point["aliases"] == ["pay"]
    assert point["language"] == "markdown"
    assert point["org_id"] == seed.org_id
    code_point = vectors.collections[outcome.collection][codes[0]["id"]]
    assert code_point["language"] == "python"
    assert code_point["path"] == "main.py"
    captured = capsys.readouterr().out
    assert MARKER not in captured
    assert SECRET not in captured
    repeat = execute_index(
        _parsed(message),
        _client(Script([])),
        ChunkRepository(chunks_dsn, schema=SCHEMA),
        vectors,
        alias=ALIAS,
    )
    assert repeat.upserted == 0
    assert len(vectors.embeds_seen) == 2
    quiet = Script([])
    again = execute_chunks(
        _job(seed),
        _client(quiet),
        JobStepRepository(chunks_dsn, schema=SCHEMA),
        ChunkRepository(chunks_dsn, schema=SCHEMA),
        source,
        trace_id="trace-db-again",
    )
    assert again.error_code is None
    assert quiet.requests == []
    assert asyncio.run(_index_rows(chunks_dsn, seed.service_id)) == 1


def test_changed_text_keeps_id_and_stale_chunk_is_deleted(
    chunks_dsn: str,
    tmp_path: Path,
) -> None:
    seed = asyncio.run(_seed(chunks_dsn))
    repo = ChunkRepository(chunks_dsn, schema=SCHEMA)
    steps = JobStepRepository(chunks_dsn, schema=SCHEMA)
    execute_chunks(
        _job(seed),
        _client(Script([_chat(_empty())])),
        steps,
        repo,
        _source(tmp_path, seed, "первый"),
        trace_id="trace-1",
    )
    first = asyncio.run(_chunks(chunks_dsn, seed.service_id))
    doc = next(row for row in first if row["kind"] == "doc")
    asyncio.run(_finish_index_jobs(chunks_dsn, seed.service_id))
    execute_chunks(
        _job(seed),
        _client(Script([_chat(_empty())])),
        steps,
        repo,
        _source(tmp_path, seed, "второй текст"),
        trace_id="trace-2",
    )
    second = asyncio.run(_chunks(chunks_dsn, seed.service_id))
    updated = next(row for row in second if row["kind"] == "doc")
    assert updated["id"] == doc["id"]
    assert updated["text"] == "второй текст"
    assert updated["content_hash"] != doc["content_hash"]
    message = asyncio.run(_index_message(chunks_dsn, seed.service_id))
    assert any(item["chunk_id"] == doc["id"] for item in message["upserts"])
    asyncio.run(_finish_index_jobs(chunks_dsn, seed.service_id))
    execute_chunks(
        _job(seed),
        _client(Script([_chat(_empty())])),
        steps,
        repo,
        _source(tmp_path, seed, "второй текст", include_section=False),
        trace_id="trace-3",
    )
    left = asyncio.run(_chunks(chunks_dsn, seed.service_id))
    stale = next(row for row in left if row["id"] == doc["id"])
    assert stale["active"] is False
    deleted = asyncio.run(_index_message(chunks_dsn, seed.service_id))
    assert doc["id"] in deleted["deletes"]


def test_active_index_job_rolls_back_chunk_text(chunks_dsn: str, tmp_path: Path) -> None:
    seed = asyncio.run(_seed(chunks_dsn))
    repo = ChunkRepository(chunks_dsn, schema=SCHEMA)
    steps = JobStepRepository(chunks_dsn, schema=SCHEMA)
    execute_chunks(
        _job(seed),
        _client(Script([_chat(_empty())])),
        steps,
        repo,
        _source(tmp_path, seed, "стабильный"),
        trace_id="trace-lock",
    )
    blocked = execute_chunks(
        _job(seed),
        _client(Script([_chat(_empty())])),
        steps,
        repo,
        _source(tmp_path, seed, "новый текст не должен сохраниться"),
        trace_id="trace-lock-2",
    )
    assert blocked.error_code == "UNHANDLED"
    assert blocked.status == "queued"
    rows = asyncio.run(_chunks(chunks_dsn, seed.service_id))
    doc = next(row for row in rows if row["kind"] == "doc")
    assert doc["text"] == "стабильный"


def test_invalid_plan_does_not_insert_chunk(chunks_dsn: str, tmp_path: Path) -> None:
    seed = asyncio.run(_seed(chunks_dsn))
    plan = {
        "doc_chunks": [{"section_slug": "overview", "start_char": 0, "end_char": 9999}],
        "code_chunks": [],
    }
    result = execute_chunks(
        _job(seed),
        _client(Script([_chat(plan)])),
        JobStepRepository(chunks_dsn, schema=SCHEMA),
        ChunkRepository(chunks_dsn, schema=SCHEMA),
        _source(tmp_path, seed, "текст"),
        trace_id="trace-bad",
    )
    assert result.error_code == "LLM_SCHEMA"
    assert result.attempt == 1
    assert asyncio.run(_chunks(chunks_dsn, seed.service_id)) == []


def test_ac_analyzer_032_alias_move_fails_job(chunks_dsn: str, tmp_path: Path) -> None:
    seed = asyncio.run(_seed(chunks_dsn))
    execute_chunks(
        _job(seed),
        _client(Script([_chat(_empty())])),
        JobStepRepository(chunks_dsn, schema=SCHEMA),
        ChunkRepository(chunks_dsn, schema=SCHEMA),
        _source(tmp_path, seed, "для переиндексации"),
        trace_id="trace-rebuild",
    )
    asyncio.run(_finish_index_jobs(chunks_dsn, seed.service_id))
    index_job = str(uuid4())
    asyncio.run(_insert_index_job(chunks_dsn, seed, index_job))
    vectors = MemoryVectors()
    vectors.move_after = 2
    message = IndexMessage(
        job_id=index_job,
        service_id=seed.service_id,
        attempt=1,
        embedding_source="det_v1",
        full_rebuild=True,
        upserts=(),
        deletes=(),
        trace_id="trace-full",
    )
    with pytest.raises(IndexAliasMoved):
        execute_index(
            message,
            _client(Script([])),
            ChunkRepository(chunks_dsn, schema=SCHEMA),
            vectors,
            alias=ALIAS,
            clock=lambda: datetime(2026, 12, 17, 8, 0, tzinfo=UTC),
        )
    status = asyncio.run(_job_status(chunks_dsn, index_job))
    assert status["status"] == "failed"
    assert status["error_code"] == "INDEX_ALIAS_MOVED"
    assert status["attempt"] == 1
    assert vectors.switched == []
    assert "docs_det_v1_1024_build_20261217080000" in vectors.deleted
    events = asyncio.run(_sse(chunks_dsn, index_job))
    assert "job.failed" in events


def _source(tmp_path: Path, seed: Seed, body: str, *, include_section: bool = True) -> Any:
    checkout = tmp_path / seed.service_id
    checkout.mkdir(exist_ok=True)
    (checkout / "main.py").write_text("def ping():\n    return 1\n", encoding="utf-8")
    sections: tuple[ChunkSection, ...] = ()
    if include_section:
        sections = (ChunkSection(seed.section_id, "overview", "Обзор", body),)
    return collect_chunks_input(checkout, repo_path="", commit_sha=COMMIT, sections=sections)


def _job(seed: Seed) -> JobCheckpoint:
    return JobCheckpoint(
        job_id=seed.job_id, service_id=seed.service_id, status="running", attempt=1
    )


def _client(script: Script) -> LlmClient:
    settings = load_settings(
        {
            "DAAS_ANALYZER_DATABASE_URL": (
                "postgres://daas_analyzer:change-me@postgres:5432/daas?sslmode=disable"
            ),
            "DAAS_RABBITMQ_URL": "amqp://daas:change-me@rabbitmq:5672/",
            "DAAS_LLM_PROVIDER": "mock",
            "DAAS_LLM_API_KEY": SECRET,
            "DAAS_LLM_MAX_RETRIES": "0",
        }
    )
    return LlmClient(
        settings,
        transport=httpx.MockTransport(script),
        rng=lambda: 0.0,
        sleep=lambda _seconds: None,
    )


def _chat(document: Mapping[str, Any]) -> httpx.Response:
    return httpx.Response(
        200,
        json={
            "choices": [{"message": {"content": json.dumps(document)}}],
            "usage": {"prompt_tokens": 1, "completion_tokens": 2, "total_tokens": 3},
        },
    )


def _empty() -> dict[str, list[object]]:
    return {"doc_chunks": [], "code_chunks": []}


def _parsed(payload: Mapping[str, Any]) -> IndexMessage:
    return IndexMessage(
        job_id=str(payload["job_id"]),
        service_id=str(payload["service_id"]),
        attempt=int(payload["attempt"]),
        embedding_source=str(payload["embedding_source"]),
        full_rebuild=bool(payload["full_rebuild"]),
        upserts=tuple(
            (str(item["chunk_id"]), str(item["content_hash"])) for item in payload["upserts"]
        ),
        deletes=tuple(str(item) for item in payload["deletes"]),
        trace_id=str(payload["trace_id"]),
    )


async def _chunks(dsn: str, service_id: str) -> list[dict[str, Any]]:
    connection = await asyncpg.connect(dsn)
    try:
        rows = await connection.fetch(
            f"""
            SELECT id::text AS id, kind::text AS kind, section_id::text AS section_id,
                   path, start_line, end_line, text, content_hash, active
            FROM {SCHEMA}.doc_chunk
            WHERE service_id = $1::uuid
            ORDER BY kind, ordinal, path
            """,
            service_id,
        )
    finally:
        await connection.close()
    return [dict(row) for row in rows]


async def _index_rows(dsn: str, service_id: str) -> int:
    connection = await asyncpg.connect(dsn)
    try:
        count = await connection.fetchval(
            f"""
            SELECT count(*) FROM {SCHEMA}.outbox
            WHERE service_id = $1::uuid AND routing_key = 'job.index'
            """,
            service_id,
        )
    finally:
        await connection.close()
    return int(count)


async def _index_message(dsn: str, service_id: str) -> dict[str, Any]:
    connection = await asyncpg.connect(dsn)
    try:
        payload = await connection.fetchval(
            f"""
            SELECT payload FROM {SCHEMA}.outbox
            WHERE service_id = $1::uuid AND routing_key = 'job.index'
            ORDER BY id DESC
            LIMIT 1
            """,
            service_id,
        )
    finally:
        await connection.close()
    if isinstance(payload, str):
        loaded = json.loads(payload)
    else:
        loaded = payload
    assert isinstance(loaded, dict)
    return loaded


async def _finish_index_jobs(dsn: str, service_id: str) -> None:
    connection = await asyncpg.connect(dsn)
    try:
        await connection.execute(
            f"""
            UPDATE {SCHEMA}.job
            SET status = 'succeeded'
            WHERE service_id = $1::uuid AND kind = 'index' AND status IN ('queued', 'running')
            """,
            service_id,
        )
    finally:
        await connection.close()


async def _insert_index_job(dsn: str, seed: Seed, job_id: str) -> None:
    connection = await asyncpg.connect(dsn)
    try:
        await connection.execute(
            f"""
            INSERT INTO {SCHEMA}.job (id, service_id, kind, status, attempt)
            VALUES ($1::uuid, $2::uuid, 'index', 'queued', 1)
            """,
            job_id,
            seed.service_id,
        )
    finally:
        await connection.close()


async def _job_status(dsn: str, job_id: str) -> dict[str, Any]:
    connection = await asyncpg.connect(dsn)
    try:
        row = await connection.fetchrow(
            f"""
            SELECT status::text AS status, error_code, attempt
            FROM {SCHEMA}.job WHERE id = $1::uuid
            """,
            job_id,
        )
    finally:
        await connection.close()
    assert row is not None
    return dict(row)


async def _sse(dsn: str, job_id: str) -> list[str]:
    connection = await asyncpg.connect(dsn)
    try:
        rows = await connection.fetch(
            f"""
            SELECT sse_event FROM {SCHEMA}.outbox
            WHERE aggregate_id = $1::uuid AND sse_event IS NOT NULL
            """,
            job_id,
        )
    finally:
        await connection.close()
    return [str(row["sse_event"]) for row in rows]


async def _seed(dsn: str) -> Seed:
    seed = Seed()
    slug = "a" + seed.org_id.replace("-", "")[:12]
    body_hash = content_hash("раздел")
    connection = await asyncpg.connect(dsn)
    try:
        await connection.execute(
            f"INSERT INTO {SCHEMA}.organization (id, slug, name) VALUES ($1::uuid, $2, 'org')",
            seed.org_id,
            slug,
        )
        await connection.execute(
            f"""
            INSERT INTO {SCHEMA}.tenant (id, org_id, name)
            VALUES ($1::uuid, $2::uuid, 'tenant')
            """,
            seed.tenant_id,
            seed.org_id,
        )
        await connection.execute(
            f"""
            INSERT INTO {SCHEMA}.service (id, tenant_id, name)
            VALUES ($1::uuid, $2::uuid, 'checkout')
            """,
            seed.service_id,
            seed.tenant_id,
        )
        await connection.execute(
            f"""
            INSERT INTO {SCHEMA}.service_alias (service_id, tenant_id, alias)
            VALUES ($1::uuid, $2::uuid, 'pay')
            """,
            seed.service_id,
            seed.tenant_id,
        )
        await connection.execute(
            f"""
            INSERT INTO {SCHEMA}.doc_section (
              id, service_id, slug, title, body_md, body_hash, commit_sha
            )
            VALUES ($1::uuid, $2::uuid, 'overview', 'Обзор', 'раздел', $3, $4)
            """,
            seed.section_id,
            seed.service_id,
            body_hash,
            COMMIT,
        )
        await connection.execute(
            f"""
            INSERT INTO {SCHEMA}.job (id, service_id, kind, status, attempt)
            VALUES ($1::uuid, $2::uuid, 'init', 'running', 1)
            """,
            seed.job_id,
            seed.service_id,
        )
    finally:
        await connection.close()
    return seed


async def _ensure_schema(dsn: str) -> None:
    connection = await asyncpg.connect(dsn)
    try:
        await connection.execute(f"DROP SCHEMA IF EXISTS {SCHEMA} CASCADE")
        await connection.execute(f"CREATE SCHEMA {SCHEMA}")
        for name, values in (
            ("chunk_kind", "'doc', 'code'"),
            ("embedding_source", "'bge_m3', 'det_v1'"),
            (
                "job_kind",
                "'init', 'update', 'index', 'resolve', 'reanalyze', 'diagnose'",
            ),
            (
                "job_status",
                "'batching', 'queued', 'running', 'waiting_llm', "
                "'succeeded', 'failed', 'cancelled'",
            ),
            ("outbox_state", "'pending', 'published', 'failed'"),
            ("step_status", "'pending', 'running', 'succeeded', 'failed', 'skipped'"),
            (
                "step_code",
                "'project_map', 'modules', 'api', 'integrations', 'documentation', 'chunks'",
            ),
        ):
            await connection.execute(f"CREATE TYPE {SCHEMA}.{name} AS ENUM ({values})")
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
            CREATE TABLE {SCHEMA}.service_alias (
              service_id uuid NOT NULL REFERENCES {SCHEMA}.service (id) ON DELETE CASCADE,
              tenant_id uuid NOT NULL,
              alias text NOT NULL,
              PRIMARY KEY (service_id, alias)
            )
            """,
            f"""
            CREATE TABLE {SCHEMA}.doc_section (
              id uuid PRIMARY KEY,
              service_id uuid NOT NULL REFERENCES {SCHEMA}.service (id) ON DELETE CASCADE,
              slug text NOT NULL,
              title text NOT NULL,
              body_md text NOT NULL,
              body_hash text NOT NULL,
              commit_sha text,
              UNIQUE (service_id, slug),
              CONSTRAINT doc_section_hash_chk CHECK (body_hash ~ '^[0-9a-f]{{64}}$')
            )
            """,
            f"""
            CREATE TABLE {SCHEMA}.doc_chunk (
              id uuid PRIMARY KEY,
              service_id uuid NOT NULL REFERENCES {SCHEMA}.service (id) ON DELETE CASCADE,
              kind {SCHEMA}.chunk_kind NOT NULL,
              section_id uuid REFERENCES {SCHEMA}.doc_section (id) ON DELETE CASCADE,
              ordinal integer NOT NULL DEFAULT 0,
              path text NOT NULL DEFAULT '',
              start_line integer,
              end_line integer,
              stable_key text NOT NULL,
              text text NOT NULL,
              content_hash text NOT NULL,
              commit_sha text,
              embedding_source {SCHEMA}.embedding_source NOT NULL,
              active boolean NOT NULL DEFAULT true,
              UNIQUE (service_id, kind, stable_key),
              CONSTRAINT doc_chunk_hash_chk CHECK (content_hash ~ '^[0-9a-f]{{64}}$'),
              CONSTRAINT doc_chunk_text_len_chk CHECK (char_length(text) <= 4000),
              CONSTRAINT doc_chunk_shape_chk CHECK (
                (
                  kind = 'doc' AND section_id IS NOT NULL AND path = ''
                  AND start_line IS NULL AND end_line IS NULL
                )
                OR (
                  kind = 'code' AND section_id IS NULL AND path <> ''
                  AND start_line >= 1 AND end_line >= start_line
                )
              )
            )
            """,
            f"""
            CREATE TABLE {SCHEMA}.job (
              id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
              service_id uuid NOT NULL REFERENCES {SCHEMA}.service (id) ON DELETE CASCADE,
              kind {SCHEMA}.job_kind NOT NULL,
              status {SCHEMA}.job_status NOT NULL,
              attempt integer NOT NULL DEFAULT 1,
              head_sha text,
              error_code text,
              error_message text,
              token_usage integer NOT NULL DEFAULT 0,
              started_at timestamptz,
              finished_at timestamptz,
              CONSTRAINT job_sha_chk CHECK (head_sha IS NULL OR head_sha ~ '^[0-9a-f]{{40}}$'),
              CONSTRAINT job_attempt_chk CHECK (attempt >= 1 AND attempt <= 5)
            )
            """,
            f"""
            CREATE UNIQUE INDEX job_one_active_kind
            ON {SCHEMA}.job (service_id, kind)
            WHERE status IN ('queued', 'running', 'waiting_llm') AND kind <> 'update'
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
            CREATE TABLE {SCHEMA}.outbox (
              id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
              exchange text,
              routing_key text,
              sse_event text,
              aggregate_type text NOT NULL,
              aggregate_id uuid NOT NULL,
              payload jsonb NOT NULL,
              tenant_id uuid,
              service_id uuid,
              state {SCHEMA}.outbox_state NOT NULL DEFAULT 'pending',
              created_at timestamptz NOT NULL DEFAULT now(),
              CONSTRAINT outbox_shape_chk CHECK (
                (
                  routing_key IS NOT NULL AND sse_event IS NULL
                  AND exchange IN ('daas.jobs', 'daas.retry', 'daas.dlx')
                )
                OR (
                  routing_key IS NULL AND sse_event IS NOT NULL
                  AND exchange IS NULL AND state = 'published'
                )
              )
            )
            """,
            f"""
            CREATE TABLE {SCHEMA}.consumer_inbox (
              consumer text NOT NULL,
              message_id text NOT NULL,
              processed_at timestamptz NOT NULL DEFAULT now(),
              PRIMARY KEY (consumer, message_id)
            )
            """,
        ]
        for statement in statements:
            await connection.execute(statement)
    finally:
        await connection.close()
