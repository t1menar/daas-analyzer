"""Шаг modules в PostgreSQL. Клиент LLM заменен моком."""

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
from daas_analyzer.db.repo import JobStepRepository
from daas_analyzer.domain.models import JobCheckpoint
from daas_analyzer.llm.client import LlmClient
from daas_analyzer.log import configure_logging
from daas_analyzer.pipelines.steps.modules import ModulesInput, execute_modules

SCHEMA_NAME = "t_an_008"
COMMIT = "e" * 40
OTHER_COMMIT = "f" * 40
MARKER = "PROMPT-MARKER-НЕ-ЛОГ"
SUMMARY = "УникальныйКаталогМодулей42"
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
def modules_dsn() -> str:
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
        self.moment = datetime(2026, 12, 17, 11, 0, tzinfo=UTC)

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
            "DAAS_STEP_TOKEN_CEILING_MODULES": "120000",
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


def _project_map() -> dict[str, Any]:
    return {
        "name": "checkout",
        "description_ru": MARKER,
        "languages": ["go"],
        "stack": [{"name": "go", "version": "1.23"}],
        "entrypoints": ["cmd/checkout/main.go"],
        "unparsed_files": [],
    }


def _catalog(**overrides: Any) -> dict[str, Any]:
    document: dict[str, Any] = {
        "modules": [
            {
                "name": "api",
                "path": "api",
                "summary_ru": SUMMARY,
                "depends_on": ["store"],
            },
            {
                "name": "store",
                "path": "store",
                "summary_ru": "Хранение заказа.",
                "depends_on": [],
            },
        ]
    }
    document.update(overrides)
    return document


def _source(**overrides: Any) -> ModulesInput:
    payload = ModulesInput(
        repo_path="services/checkout",
        commit_sha=COMMIT,
        project_map=_project_map(),
        directories=("api", "store", "tests"),
    )
    for key, value in overrides.items():
        object.__setattr__(payload, key, value)
    return payload


def _run(
    dsn: str,
    seed: Seed,
    script: Script,
    source: ModulesInput | None = None,
    *,
    clock: Clock | None = None,
) -> JobCheckpoint:
    job = JobCheckpoint(
        job_id=seed.job_id,
        service_id=seed.service_id,
        status="running",
        attempt=1,
    )
    return execute_modules(
        job,
        _client(script),
        JobStepRepository(dsn, schema=SCHEMA_NAME),
        source or _source(),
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


async def _seed(dsn: str, *, description: str = "") -> Seed:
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


async def _description(dsn: str, service_id: str) -> str:
    connection = await asyncpg.connect(dsn)
    try:
        value = await connection.fetchval(
            f"SELECT description FROM {SCHEMA_NAME}.service WHERE id = $1::uuid",
            service_id,
        )
    finally:
        await connection.close()
    assert isinstance(value, str)
    return value


async def _read_step(dsn: str, job_id: str) -> asyncpg.Record:
    connection = await asyncpg.connect(dsn)
    try:
        row = await connection.fetchrow(
            f"""
            SELECT status::text AS status, input_hash, output, error_code, token_usage
            FROM {SCHEMA_NAME}.job_step
            WHERE job_id = $1::uuid AND step_code = 'modules'::{SCHEMA_NAME}.step_code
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


def test_ac_analyzer_038_db_restart_keeps_catalog_and_skips_llm(
    modules_dsn: str,
    capsys: pytest.CaptureFixture[str],
) -> None:
    seed = asyncio.run(_seed(modules_dsn, description=MANUAL))
    catalog = _catalog()
    try:
        first_script = Script([_chat(catalog)])
        first = _run(modules_dsn, seed, first_script)
        stored = asyncio.run(_read_step(modules_dsn, seed.job_id))
        description = asyncio.run(_description(modules_dsn, seed.service_id))
        second_script = Script([])
        second = _run(modules_dsn, seed, second_script)
        again = asyncio.run(_read_step(modules_dsn, seed.job_id))
        logged = capsys.readouterr().out
    finally:
        asyncio.run(_cleanup(modules_dsn, seed))

    assert first.steps["modules"].status == "succeeded"
    assert first.error_code is None
    assert len(first_script.requests) == 1
    assert description == MANUAL
    assert stored["status"] == "succeeded"
    assert stored["error_code"] is None
    assert stored["token_usage"] == 3
    assert _output_content(stored["output"]) == catalog
    assert second_script.requests == []
    assert second.steps["modules"].calls == ()
    assert second.steps["modules"].status == "succeeded"
    assert second.steps["modules"].output["content"] == catalog
    assert second.steps["modules"].input_hash == stored["input_hash"]
    assert again["input_hash"] == stored["input_hash"]
    assert _output_content(again["output"]) == catalog
    assert SUMMARY not in logged
    assert MARKER not in logged
    assert SECRET not in logged
    assert "change-me" not in logged
    assert "modules_saved" in logged


def test_db_invalid_schema_stores_failed_checkpoint(modules_dsn: str) -> None:
    seed = asyncio.run(_seed(modules_dsn, description=MANUAL))
    broken = {"modules": [{"name": "api"}]}
    try:
        script = Script([_chat(broken), _chat(broken)])
        result = _run(modules_dsn, seed, script)
        description = asyncio.run(_description(modules_dsn, seed.service_id))
        step = asyncio.run(_read_step(modules_dsn, seed.job_id))
    finally:
        asyncio.run(_cleanup(modules_dsn, seed))
    assert result.error_code == "LLM_SCHEMA"
    assert result.status == "failed"
    assert result.attempt == 1
    assert description == MANUAL
    assert step["status"] == "failed"
    assert step["error_code"] == "LLM_SCHEMA"
    parsed: object = (
        json.loads(step["output"]) if isinstance(step["output"], str) else step["output"]
    )
    assert parsed == {}


def test_db_other_commit_replaces_catalog(modules_dsn: str) -> None:
    seed = asyncio.run(_seed(modules_dsn))
    fresh = _catalog(
        modules=[
            {
                "name": "billing",
                "path": "billing",
                "summary_ru": "Счета.",
                "depends_on": [],
            }
        ]
    )
    try:
        first = Script([_chat(_catalog())])
        _run(modules_dsn, seed, first)
        before = asyncio.run(_read_step(modules_dsn, seed.job_id))
        second = Script([_chat(fresh)])
        result = _run(modules_dsn, seed, second, _source(commit_sha=OTHER_COMMIT))
        after = asyncio.run(_read_step(modules_dsn, seed.job_id))
    finally:
        asyncio.run(_cleanup(modules_dsn, seed))
    assert len(first.requests) == 1
    assert len(second.requests) == 1
    assert result.steps["modules"].output["content"] == fresh
    assert after["input_hash"] != before["input_hash"]
    assert after["status"] == "succeeded"
    assert _output_content(after["output"]) == fresh


def test_db_transport_failure_keeps_failed_row(modules_dsn: str) -> None:
    seed = asyncio.run(_seed(modules_dsn, description=MANUAL))
    try:
        script = Script(
            [
                httpx.Response(429, json={"error": {"message": "fail"}}),
                httpx.Response(429, json={"error": {"message": "fail"}}),
            ]
        )
        result = _run(modules_dsn, seed, script)
        description = asyncio.run(_description(modules_dsn, seed.service_id))
        step = asyncio.run(_read_step(modules_dsn, seed.job_id))
    finally:
        asyncio.run(_cleanup(modules_dsn, seed))
    assert result.error_code == "LLM_TRANSPORT"
    assert result.status == "queued"
    assert result.attempt == 2
    assert description == MANUAL
    assert step["status"] == "failed"
    assert step["error_code"] == "LLM_TRANSPORT"
    parsed: object = (
        json.loads(step["output"]) if isinstance(step["output"], str) else step["output"]
    )
    assert parsed == {}
