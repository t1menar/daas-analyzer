"""Шаг project_map в PostgreSQL. Клиент LLM заменен моком."""

from __future__ import annotations

import asyncio
import json
import os
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import uuid4

import asyncpg
import httpx
import pytest

from daas_analyzer.config import load_settings
from daas_analyzer.db.repo import DatabaseUnreachable, JobStepRepository, ProjectMapRepository
from daas_analyzer.domain.errors import AnalyzerError
from daas_analyzer.domain.models import JobCheckpoint, StackComponent
from daas_analyzer.llm.client import LlmClient
from daas_analyzer.log import configure_logging
from daas_analyzer.pipelines.steps.project_map import ProjectMapInput, execute_project_map

SCHEMA_NAME = "t_an_007"
COMMIT = "e" * 40
MARKER = "PROMPT-MARKER-НЕ-ЛОГ"
DESCRIPTION = "УникальноеОписаниеСервиса42"
MANUAL = "Описание заполнено вручную."
SECRET = "super-secret-llm-key"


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
def passport_dsn() -> str:
    dsn = database_url()
    asyncio.run(_ensure_schema(dsn))
    return dsn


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


class Clock:
    def __init__(self) -> None:
        self.moment = datetime(2026, 12, 17, 9, 0, tzinfo=UTC)

    def __call__(self) -> datetime:
        current = self.moment
        self.moment = current + timedelta(seconds=1)
        return current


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
            "DAAS_STEP_TOKEN_CEILING_PROJECT_MAP": "80000",
        }
    )
    return LlmClient(
        settings,
        transport=httpx.MockTransport(script),
        rng=lambda: 0.0,
        sleep=lambda _seconds: None,
    )


def _chat(document: dict[str, Any]) -> httpx.Response:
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
            "usage": {"prompt_tokens": 1, "completion_tokens": 2, "total_tokens": 3},
        },
    )


def _map(**overrides: Any) -> dict[str, Any]:
    document: dict[str, Any] = {
        "name": "checkout",
        "description_ru": DESCRIPTION,
        "languages": ["go"],
        "stack": [{"name": "go", "version": "1.23"}],
        "entrypoints": ["cmd/checkout/main.go"],
        "unparsed_files": [],
    }
    document.update(overrides)
    return document


def _source() -> ProjectMapInput:
    return ProjectMapInput(
        repo_url="https://example.test/checkout",
        repo_path="",
        target_branch="main",
        commit_sha=COMMIT,
        tree=("README.md", "go.mod"),
        readmes=f"readme\n{MARKER}\n",
    )


def _run(
    dsn: str,
    seed: Seed,
    script: Script,
    *,
    clock: Clock | None = None,
) -> JobCheckpoint:
    job = JobCheckpoint(
        job_id=seed.job_id,
        service_id=seed.service_id,
        status="running",
        attempt=1,
    )
    return execute_project_map(
        job,
        _client(script),
        JobStepRepository(dsn, schema=SCHEMA_NAME),
        ProjectMapRepository(dsn, schema=SCHEMA_NAME),
        _source(),
        clock=clock or Clock(),
    )


async def _ensure_schema(dsn: str) -> None:
    connection = await asyncpg.connect(dsn)
    try:
        await connection.execute(f"CREATE SCHEMA IF NOT EXISTS {SCHEMA_NAME}")
        await connection.execute(
            f"""
            DO $$
            BEGIN
              CREATE TYPE {SCHEMA_NAME}.step_status AS ENUM (
                'pending', 'running', 'succeeded', 'failed', 'skipped'
              );
            EXCEPTION
              WHEN duplicate_object THEN NULL;
            END
            $$
            """
        )
        await connection.execute(
            f"""
            DO $$
            BEGIN
              CREATE TYPE {SCHEMA_NAME}.step_code AS ENUM (
                'project_map', 'modules', 'api', 'integrations', 'documentation', 'chunks'
              );
            EXCEPTION
              WHEN duplicate_object THEN NULL;
            END
            $$
            """
        )
        await connection.execute(
            f"""
            CREATE TABLE IF NOT EXISTS {SCHEMA_NAME}.organization (
              id uuid PRIMARY KEY,
              slug text NOT NULL UNIQUE,
              name text NOT NULL
            )
            """
        )
        await connection.execute(
            f"""
            CREATE TABLE IF NOT EXISTS {SCHEMA_NAME}.tenant (
              id uuid PRIMARY KEY,
              org_id uuid NOT NULL REFERENCES {SCHEMA_NAME}.organization (id),
              name text NOT NULL
            )
            """
        )
        await connection.execute(
            f"""
            CREATE TABLE IF NOT EXISTS {SCHEMA_NAME}.service (
              id uuid PRIMARY KEY,
              tenant_id uuid NOT NULL REFERENCES {SCHEMA_NAME}.tenant (id),
              name text NOT NULL,
              description text NOT NULL DEFAULT ''
            )
            """
        )
        await connection.execute(
            f"""
            CREATE TABLE IF NOT EXISTS {SCHEMA_NAME}.service_stack (
              id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
              service_id uuid NOT NULL REFERENCES {SCHEMA_NAME}.service (id) ON DELETE CASCADE,
              name text NOT NULL,
              version text NOT NULL DEFAULT '',
              UNIQUE (service_id, name)
            )
            """
        )
        await connection.execute(
            f"""
            CREATE TABLE IF NOT EXISTS {SCHEMA_NAME}.job (
              id uuid PRIMARY KEY,
              service_id uuid NOT NULL REFERENCES {SCHEMA_NAME}.service (id),
              kind text NOT NULL,
              status text NOT NULL,
              attempt integer NOT NULL DEFAULT 1,
              token_usage integer NOT NULL DEFAULT 0
            )
            """
        )
        await connection.execute(
            f"""
            CREATE TABLE IF NOT EXISTS {SCHEMA_NAME}.job_step (
              id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
              job_id uuid NOT NULL REFERENCES {SCHEMA_NAME}.job (id) ON DELETE CASCADE,
              service_id uuid NOT NULL REFERENCES {SCHEMA_NAME}.service (id) ON DELETE CASCADE,
              step_code {SCHEMA_NAME}.step_code NOT NULL,
              status {SCHEMA_NAME}.step_status NOT NULL DEFAULT 'pending',
              input_hash text,
              output jsonb,
              error_code text,
              error_message text,
              token_usage integer NOT NULL DEFAULT 0,
              started_at timestamptz,
              finished_at timestamptz,
              UNIQUE (job_id, step_code)
            )
            """
        )
    finally:
        await connection.close()


async def _seed(
    dsn: str,
    *,
    description: str = "",
    stack: Sequence[tuple[str, str]] = (),
) -> Seed:
    seed = Seed(str(uuid4()), str(uuid4()), str(uuid4()), str(uuid4()))
    slug = "s" + seed.org_id.replace("-", "")[:12]
    connection = await asyncpg.connect(dsn)
    try:
        await connection.execute(
            f"""
            INSERT INTO {SCHEMA_NAME}.organization (id, slug, name)
            VALUES ($1::uuid, $2, 'org')
            """,
            seed.org_id,
            slug,
        )
        await connection.execute(
            f"""
            INSERT INTO {SCHEMA_NAME}.tenant (id, org_id, name)
            VALUES ($1::uuid, $2::uuid, 'tenant')
            """,
            seed.tenant_id,
            seed.org_id,
        )
        await connection.execute(
            f"""
            INSERT INTO {SCHEMA_NAME}.service (id, tenant_id, name, description)
            VALUES ($1::uuid, $2::uuid, $3, $4)
            """,
            seed.service_id,
            seed.tenant_id,
            slug,
            description,
        )
        await connection.execute(
            f"""
            INSERT INTO {SCHEMA_NAME}.job (id, service_id, kind, status)
            VALUES ($1::uuid, $2::uuid, 'init', 'running')
            """,
            seed.job_id,
            seed.service_id,
        )
        for name, version in stack:
            await connection.execute(
                f"""
                INSERT INTO {SCHEMA_NAME}.service_stack (service_id, name, version)
                VALUES ($1::uuid, $2, $3)
                """,
                seed.service_id,
                name,
                version,
            )
    finally:
        await connection.close()
    return seed


async def _cleanup(dsn: str, seed: Seed) -> None:
    connection = await asyncpg.connect(dsn)
    try:
        await connection.execute(
            f"DELETE FROM {SCHEMA_NAME}.job WHERE id = $1::uuid",
            seed.job_id,
        )
        await connection.execute(
            f"DELETE FROM {SCHEMA_NAME}.service WHERE id = $1::uuid",
            seed.service_id,
        )
        await connection.execute(
            f"DELETE FROM {SCHEMA_NAME}.tenant WHERE id = $1::uuid",
            seed.tenant_id,
        )
        await connection.execute(
            f"DELETE FROM {SCHEMA_NAME}.organization WHERE id = $1::uuid",
            seed.org_id,
        )
    finally:
        await connection.close()


async def _read_passport(dsn: str, service_id: str) -> tuple[str, list[tuple[str, str]]]:
    connection = await asyncpg.connect(dsn)
    try:
        description = await connection.fetchval(
            f"SELECT description FROM {SCHEMA_NAME}.service WHERE id = $1::uuid",
            service_id,
        )
        rows = await connection.fetch(
            f"""
            SELECT name, version
            FROM {SCHEMA_NAME}.service_stack
            WHERE service_id = $1::uuid
            ORDER BY name
            """,
            service_id,
        )
    finally:
        await connection.close()
    assert isinstance(description, str)
    return description, [(str(row["name"]), str(row["version"])) for row in rows]


async def _read_step(dsn: str, job_id: str) -> asyncpg.Record:
    connection = await asyncpg.connect(dsn)
    try:
        row = await connection.fetchrow(
            f"""
            SELECT status::text AS status, input_hash, output, error_code, token_usage
            FROM {SCHEMA_NAME}.job_step
            WHERE job_id = $1::uuid AND step_code = 'project_map'::{SCHEMA_NAME}.step_code
            """,
            job_id,
        )
    finally:
        await connection.close()
    assert row is not None
    return row


def _output_content(value: object) -> dict[str, Any]:
    parsed: object = json.loads(value) if isinstance(value, str) else value
    assert isinstance(parsed, dict)
    content = parsed["content"]
    assert isinstance(content, dict)
    return content


def test_ac_analyzer_037_db_empty_description_and_stack_are_written(
    passport_dsn: str,
    capsys: pytest.CaptureFixture[str],
) -> None:
    seed = asyncio.run(_seed(passport_dsn, stack=(("java", "17"),)))
    try:
        script = Script([_chat(_map())])
        result = _run(passport_dsn, seed, script)
        description, stack = asyncio.run(_read_passport(passport_dsn, seed.service_id))
        step = asyncio.run(_read_step(passport_dsn, seed.job_id))
        logged = capsys.readouterr().out
    finally:
        asyncio.run(_cleanup(passport_dsn, seed))

    assert result.steps["project_map"].status == "succeeded"
    assert result.error_code is None
    assert len(script.requests) == 1
    assert description == DESCRIPTION
    assert stack == [("go", "1.23")]
    assert step["status"] == "succeeded"
    assert step["error_code"] is None
    assert _output_content(step["output"])["description_ru"] == DESCRIPTION
    assert _output_content(step["output"])["stack"] == [{"name": "go", "version": "1.23"}]
    assert MARKER not in logged
    assert SECRET not in logged
    assert DESCRIPTION not in logged
    assert "change-me" not in logged
    assert "project_map_saved" in logged


def test_db_manual_description_is_kept_and_stack_replaced(passport_dsn: str) -> None:
    seed = asyncio.run(
        _seed(passport_dsn, description=MANUAL, stack=(("java", "17"), ("go", "1.21")))
    )
    try:
        script = Script([_chat(_map())])
        _run(passport_dsn, seed, script)
        description, stack = asyncio.run(_read_passport(passport_dsn, seed.service_id))
    finally:
        asyncio.run(_cleanup(passport_dsn, seed))
    assert description == MANUAL
    assert stack == [("go", "1.23")]


def test_db_whitespace_description_is_replaced(passport_dsn: str) -> None:
    seed = asyncio.run(_seed(passport_dsn, description=" \n\t "))
    try:
        _run(passport_dsn, seed, Script([_chat(_map())]))
        description, stack = asyncio.run(_read_passport(passport_dsn, seed.service_id))
    finally:
        asyncio.run(_cleanup(passport_dsn, seed))
    assert description == DESCRIPTION
    assert stack == [("go", "1.23")]


def test_db_empty_stack_clears_previous_rows(passport_dsn: str) -> None:
    seed = asyncio.run(_seed(passport_dsn, description=MANUAL, stack=(("java", "17"),)))
    try:
        _run(passport_dsn, seed, Script([_chat(_map(stack=[]))]))
        description, stack = asyncio.run(_read_passport(passport_dsn, seed.service_id))
    finally:
        asyncio.run(_cleanup(passport_dsn, seed))
    assert description == MANUAL
    assert stack == []


def test_db_invalid_schema_does_not_write_passport(passport_dsn: str) -> None:
    seed = asyncio.run(_seed(passport_dsn, description="", stack=(("java", "17"),)))
    broken = {"name": "checkout"}
    try:
        script = Script([_chat(broken), _chat(broken)])
        result = _run(passport_dsn, seed, script)
        description, stack = asyncio.run(_read_passport(passport_dsn, seed.service_id))
        step = asyncio.run(_read_step(passport_dsn, seed.job_id))
    finally:
        asyncio.run(_cleanup(passport_dsn, seed))
    assert result.error_code == "LLM_SCHEMA"
    assert result.status == "failed"
    assert result.attempt == 1
    assert description == ""
    assert stack == [("java", "17")]
    assert step["status"] == "failed"
    assert step["error_code"] == "LLM_SCHEMA"


def test_db_checkpoint_skips_llm_and_keeps_written_description(passport_dsn: str) -> None:
    seed = asyncio.run(_seed(passport_dsn, stack=(("java", "17"),)))
    try:
        first = Script([_chat(_map())])
        _run(passport_dsn, seed, first)
        connection = asyncio.run(_replace_stack(passport_dsn, seed.service_id))
        assert connection == [("java", "21")]
        second = Script([])
        result = _run(passport_dsn, seed, second)
        description, stack = asyncio.run(_read_passport(passport_dsn, seed.service_id))
    finally:
        asyncio.run(_cleanup(passport_dsn, seed))
    assert first.requests
    assert second.requests == []
    assert result.steps["project_map"].calls == ()
    assert result.steps["project_map"].status == "succeeded"
    assert description == DESCRIPTION
    assert stack == [("go", "1.23")]


def test_repository_keeps_manual_description_even_if_caller_passes_text(
    passport_dsn: str,
) -> None:
    seed = asyncio.run(_seed(passport_dsn, description=MANUAL, stack=(("java", "17"),)))
    try:
        repo = ProjectMapRepository(passport_dsn, schema=SCHEMA_NAME)
        assert repo.description(seed.service_id) == MANUAL
        repo.apply(
            seed.service_id,
            description="Новое описание не должно затереть ручное.",
            stack=(StackComponent("go", "1.23"),),
        )
        description, stack = asyncio.run(_read_passport(passport_dsn, seed.service_id))
    finally:
        asyncio.run(_cleanup(passport_dsn, seed))
    assert description == MANUAL
    assert stack == [("go", "1.23")]


def test_repository_rolls_back_description_when_stack_conflicts(passport_dsn: str) -> None:
    seed = asyncio.run(_seed(passport_dsn))
    try:
        repo = ProjectMapRepository(passport_dsn, schema=SCHEMA_NAME)
        with pytest.raises(AnalyzerError) as caught:
            repo.apply(
                seed.service_id,
                description=DESCRIPTION,
                stack=(StackComponent("go", "1.23"), StackComponent("go", "1.22")),
            )
        description, stack = asyncio.run(_read_passport(passport_dsn, seed.service_id))
    finally:
        asyncio.run(_cleanup(passport_dsn, seed))
    assert caught.value.code == "UNHANDLED"
    assert str(caught.value) == "Не удалось записать карту проекта"
    assert "change-me" not in str(caught.value)
    assert description == ""
    assert stack == []


def test_repository_rejects_unsafe_schema_name() -> None:
    with pytest.raises(ValueError, match="недопустимо"):
        ProjectMapRepository(database_url(), schema="t_an_007;drop")


def test_repository_hides_dsn_when_database_is_down() -> None:
    repo = ProjectMapRepository(
        "postgresql://daas:change-me@127.0.0.1:1/daas",
        schema=SCHEMA_NAME,
    )
    with pytest.raises(DatabaseUnreachable) as caught:
        repo.description("00000000-0000-4000-8000-000000000712")
    assert str(caught.value) == "Не удалось подключиться к базе"
    assert "change-me" not in str(caught.value)
    assert "127.0.0.1" not in str(caught.value)


async def _replace_stack(dsn: str, service_id: str) -> list[tuple[str, str]]:
    connection = await asyncpg.connect(dsn)
    try:
        await connection.execute(
            f"DELETE FROM {SCHEMA_NAME}.service_stack WHERE service_id = $1::uuid",
            service_id,
        )
        await connection.execute(
            f"""
            INSERT INTO {SCHEMA_NAME}.service_stack (service_id, name, version)
            VALUES ($1::uuid, 'java', '21')
            """,
            service_id,
        )
    finally:
        await connection.close()
    _description, stack = await _read_passport(dsn, service_id)
    return stack
