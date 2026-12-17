"""Чекпоинты job_step в PostgreSQL. Клиент LLM заменен моком."""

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
from daas_analyzer.db.repo import DatabaseUnreachable, JobStepRepository
from daas_analyzer.domain.errors import AnalyzerError
from daas_analyzer.domain.models import JobCheckpoint, StepCheckpoint
from daas_analyzer.llm.client import ChatMessage, LlmClient
from daas_analyzer.llm.step import canonical_input_hash
from daas_analyzer.log import configure_logging
from daas_analyzer.pipelines.init import StepPlan, resume_init_steps

SCHEMA_NAME = "t_an_006"
COMMIT = "c" * 40
OTHER_COMMIT = "d" * 40
PROMPT_MARKER = "PROMPT-MARKER-НЕ-ЛОГ"
SAVED_MODULES = "сохраненные-модули"
SAVED_MAP = "сохраненная-карта"
STEP_SCHEMA: dict[str, Any] = {
    "type": "object",
    "additionalProperties": False,
    "required": ["name"],
    "properties": {"name": {"type": "string", "minLength": 1}},
}
VALID = {"name": "checkout"}
VALID_TEXT = json.dumps(VALID, ensure_ascii=False, separators=(",", ":"))
USAGE = {"prompt_tokens": 1, "completion_tokens": 2, "total_tokens": 3}
STARTED = datetime(2026, 12, 17, 6, 30, tzinfo=UTC)
FINISHED = datetime(2026, 12, 17, 6, 31, tzinfo=UTC)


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
def checkpoint_dsn() -> str:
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
        self.moment = datetime(2026, 12, 17, 7, 0, tzinfo=UTC)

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
            "DAAS_LLM_MAX_RETRIES": "3",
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
            "usage": USAGE,
        },
    )


def _plan(step_code: str, commit_sha: str, text: str) -> StepPlan:
    return StepPlan(
        step_code=step_code,
        schema_name=step_code,
        role="analysis",
        messages=(ChatMessage("user", text),),
        schema=STEP_SCHEMA,
        commit_sha=commit_sha,
    )


def _schema_names(requests: Sequence[httpx.Request]) -> list[str]:
    names: list[str] = []
    for request in requests:
        payload = json.loads(request.content.decode("utf-8"))
        names.append(payload["response_format"]["json_schema"]["name"])
    return names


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
              name text NOT NULL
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


async def _seed(dsn: str) -> Seed:
    seed = Seed(str(uuid4()), str(uuid4()), str(uuid4()), str(uuid4()))
    slug = seed.org_id.replace("-", "")[:12]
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
            INSERT INTO {SCHEMA_NAME}.service (id, tenant_id, name)
            VALUES ($1::uuid, $2::uuid, $3)
            """,
            seed.service_id,
            seed.tenant_id,
            slug,
        )
        await connection.execute(
            f"""
            INSERT INTO {SCHEMA_NAME}.job (id, service_id, kind, status, token_usage)
            VALUES ($1::uuid, $2::uuid, 'init', 'running', 12)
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


async def _insert_step(
    dsn: str,
    seed: Seed,
    step: StepCheckpoint,
    *,
    started_at: datetime = STARTED,
    finished_at: datetime | None = FINISHED,
) -> None:
    connection = await asyncpg.connect(dsn)
    try:
        await connection.execute(
            f"""
            INSERT INTO {SCHEMA_NAME}.job_step (
              job_id, service_id, step_code, status, input_hash, output,
              error_code, error_message, token_usage, started_at, finished_at
            )
            VALUES (
              $1::uuid, $2::uuid, $3::{SCHEMA_NAME}.step_code, $4::{SCHEMA_NAME}.step_status,
              $5, $6::jsonb, $7, $8, $9, $10, $11
            )
            """,
            seed.job_id,
            seed.service_id,
            step.step_code,
            step.status,
            step.input_hash,
            json.dumps(step.output, ensure_ascii=False),
            step.error_code,
            step.error_message,
            step.token_usage,
            started_at,
            finished_at,
        )
    finally:
        await connection.close()


async def _read_step(dsn: str, job_id: str, step_code: str) -> asyncpg.Record:
    connection = await asyncpg.connect(dsn)
    try:
        row = await connection.fetchrow(
            f"""
            SELECT status::text AS status, input_hash, output, error_code, error_message,
                   token_usage, started_at, finished_at
            FROM {SCHEMA_NAME}.job_step
            WHERE job_id = $1::uuid AND step_code = $2::{SCHEMA_NAME}.step_code
            """,
            job_id,
            step_code,
        )
    finally:
        await connection.close()
    assert row is not None
    return row


def _output(name: str, tokens: int) -> dict[str, Any]:
    return {"usage_estimated": False, "content": {"name": name}, "tokens": tokens}


def _checkpoint(
    step_code: str, digest: str, name: str, *, status: str = "succeeded"
) -> StepCheckpoint:
    return StepCheckpoint(
        step_code=step_code,
        status=status,
        output=_output(name, 4),
        token_usage=4 if status == "succeeded" else 0,
        calls=(),
        input_hash=digest,
        error_code="LLM_TRANSPORT" if status == "failed" else None,
        error_message="Транспорт модели исчерпал повторы" if status == "failed" else None,
    )


def _run(
    dsn: str,
    seed: Seed,
    script: Script,
    plans: Sequence[StepPlan],
    *,
    token_usage: int = 12,
    clock: Clock | None = None,
) -> JobCheckpoint:
    repo = JobStepRepository(dsn, schema=SCHEMA_NAME)
    job = JobCheckpoint(
        job_id=seed.job_id,
        service_id=seed.service_id,
        status="running",
        attempt=1,
        token_usage=token_usage,
    )
    return resume_init_steps(
        job,
        _client(script),
        plans,
        repo,
        clock=clock or Clock(),
    )


def test_repository_rejects_unsafe_schema_name() -> None:
    with pytest.raises(ValueError, match="Имя схемы чекпоинтов недопустимо"):
        JobStepRepository(database_url(), schema="t_an_006;drop")


def test_repository_hides_dsn_when_database_is_down() -> None:
    repo = JobStepRepository("postgresql://daas:change-me@127.0.0.1:1/daas")
    with pytest.raises(DatabaseUnreachable) as load_error:
        repo.load("00000000-0000-4000-8000-000000000611")
    assert str(load_error.value) == "Не удалось подключиться к базе"
    assert "change-me" not in str(load_error.value)
    assert "127.0.0.1" not in str(load_error.value)
    step = StepCheckpoint(
        step_code="modules",
        status="succeeded",
        output={"content": {"name": "x"}},
        token_usage=1,
        calls=(),
        input_hash="ab" * 32,
    )
    with pytest.raises(DatabaseUnreachable) as save_error:
        repo.save(
            "00000000-0000-4000-8000-000000000611", "00000000-0000-4000-8000-000000000612", step
        )
    assert "change-me" not in str(save_error.value)


def test_repository_invalid_job_id_hides_driver_text(checkpoint_dsn: str) -> None:
    repo = JobStepRepository(checkpoint_dsn, schema=SCHEMA_NAME)
    with pytest.raises(AnalyzerError) as exc:
        repo.load("not-a-uuid")
    assert exc.value.code == "UNHANDLED"
    assert exc.value.message == "Не удалось прочитать чекпоинт шага"
    assert "not-a-uuid" not in exc.value.message
    assert "change-me" not in str(exc.value)


def test_repository_roundtrip_updates_one_row(checkpoint_dsn: str) -> None:
    seed = asyncio.run(_seed(checkpoint_dsn))
    try:
        repo = JobStepRepository(checkpoint_dsn, schema=SCHEMA_NAME)
        digest = "ab" * 32
        failed = _checkpoint("modules", digest, "черновик", status="failed")
        failed.started_at = STARTED
        repo.save(seed.job_id, seed.service_id, failed)
        done = _checkpoint("modules", digest, SAVED_MODULES)
        done.started_at = STARTED
        done.finished_at = FINISHED
        repo.save(seed.job_id, seed.service_id, done)
        loaded = repo.load(seed.job_id)
        assert set(loaded) == {"modules"}
        step = loaded["modules"]
        assert step.status == "succeeded"
        assert step.input_hash == digest
        assert step.output["content"]["name"] == SAVED_MODULES
        assert step.error_code is None
        assert step.error_message is None
        assert step.token_usage == 4
        assert step.calls == ()
        assert step.started_at == STARTED
        assert step.finished_at == FINISHED
        count = asyncio.run(_count_steps(checkpoint_dsn, seed.job_id))
        assert count == 1
    finally:
        asyncio.run(_cleanup(checkpoint_dsn, seed))


def test_repository_rejects_non_object_output(checkpoint_dsn: str) -> None:
    seed = asyncio.run(_seed(checkpoint_dsn))
    try:
        digest = canonical_input_hash(
            commit_sha=COMMIT,
            schema_name="modules",
            messages=(ChatMessage("user", "модули"),),
        )
        step = _checkpoint("modules", digest, SAVED_MODULES)
        asyncio.run(_insert_step(checkpoint_dsn, seed, step))
        asyncio.run(_set_output(checkpoint_dsn, seed.job_id, "[]"))
        repo = JobStepRepository(checkpoint_dsn, schema=SCHEMA_NAME)
        with pytest.raises(AnalyzerError) as exc:
            repo.load(seed.job_id)
        assert exc.value.message == "Чекпоинт шага содержит не объект"
        assert "change-me" not in str(exc.value)
    finally:
        asyncio.run(_cleanup(checkpoint_dsn, seed))


def test_ac_analyzer_001_db_resume_skips_modules_and_restarts_api(
    checkpoint_dsn: str,
    capsys: pytest.CaptureFixture[str],
) -> None:
    seed = asyncio.run(_seed(checkpoint_dsn))
    try:
        map_hash = canonical_input_hash(
            commit_sha=COMMIT,
            schema_name="project_map",
            messages=(ChatMessage("user", "карта"),),
        )
        module_hash = canonical_input_hash(
            commit_sha=COMMIT,
            schema_name="modules",
            messages=(ChatMessage("user", PROMPT_MARKER),),
        )
        api_hash = canonical_input_hash(
            commit_sha=COMMIT,
            schema_name="api",
            messages=(ChatMessage("user", "контракты"),),
        )
        asyncio.run(
            _insert_step(
                checkpoint_dsn,
                seed,
                _checkpoint("project_map", map_hash, SAVED_MAP),
            )
        )
        asyncio.run(
            _insert_step(
                checkpoint_dsn,
                seed,
                _checkpoint("modules", module_hash, SAVED_MODULES),
            )
        )
        asyncio.run(
            _insert_step(
                checkpoint_dsn,
                seed,
                _checkpoint("api", api_hash, "черновик", status="running"),
                finished_at=None,
            )
        )
        before_map = asyncio.run(_read_step(checkpoint_dsn, seed.job_id, "project_map"))
        before_modules = asyncio.run(_read_step(checkpoint_dsn, seed.job_id, "modules"))
        script = Script([_chat(VALID_TEXT)])
        result = _run(
            checkpoint_dsn,
            seed,
            script,
            [
                _plan("project_map", COMMIT, "карта"),
                _plan("modules", COMMIT, PROMPT_MARKER),
                _plan("api", COMMIT, "контракты"),
            ],
        )
        assert _schema_names(script.requests) == ["api"]
        assert result.steps["project_map"].output["content"]["name"] == SAVED_MAP
        assert result.steps["modules"].output["content"]["name"] == SAVED_MODULES
        assert result.steps["modules"].calls == ()
        assert result.steps["api"].status == "succeeded"
        assert result.steps["api"].output["content"] == VALID
        assert result.steps["api"].input_hash == api_hash
        assert result.error_code is None
        after_map = asyncio.run(_read_step(checkpoint_dsn, seed.job_id, "project_map"))
        after_modules = asyncio.run(_read_step(checkpoint_dsn, seed.job_id, "modules"))
        assert dict(before_map) == dict(after_map)
        assert dict(before_modules) == dict(after_modules)
        api_row = asyncio.run(_read_step(checkpoint_dsn, seed.job_id, "api"))
        assert api_row["status"] == "succeeded"
        assert api_row["input_hash"] == api_hash
        assert json.loads(api_row["output"])["content"] == VALID
        assert api_row["finished_at"] == datetime(2026, 12, 17, 7, 0, 1, tzinfo=UTC)
        logged = capsys.readouterr().out
        assert PROMPT_MARKER not in logged
        assert SAVED_MODULES not in logged
        assert "change-me" not in logged
        calls_before = len(script.requests)
        later = Clock()
        later.moment = datetime(2026, 12, 17, 8, 0, tzinfo=UTC)
        second = _run(
            checkpoint_dsn,
            seed,
            script,
            [
                _plan("project_map", COMMIT, "карта"),
                _plan("modules", COMMIT, PROMPT_MARKER),
                _plan("api", COMMIT, "контракты"),
            ],
            token_usage=result.token_usage,
            clock=later,
        )
        assert len(script.requests) == calls_before
        assert second.steps["api"].output["content"] == VALID
        assert second.steps["modules"].calls == ()
        api_again = asyncio.run(_read_step(checkpoint_dsn, seed.job_id, "api"))
        assert api_again["finished_at"] == api_row["finished_at"]
        assert api_again["input_hash"] == api_hash
    finally:
        asyncio.run(_cleanup(checkpoint_dsn, seed))


def test_ac_analyzer_002_db_modules_hash_skips_llm_and_returns_saved(
    checkpoint_dsn: str,
    capsys: pytest.CaptureFixture[str],
) -> None:
    seed = asyncio.run(_seed(checkpoint_dsn))
    try:
        digest = canonical_input_hash(
            commit_sha=COMMIT,
            schema_name="modules",
            messages=(ChatMessage("user", PROMPT_MARKER),),
        )
        asyncio.run(
            _insert_step(checkpoint_dsn, seed, _checkpoint("modules", digest, SAVED_MODULES))
        )
        script = Script([])
        result = _run(checkpoint_dsn, seed, script, [_plan("modules", COMMIT, PROMPT_MARKER)])
        assert script.requests == []
        assert result.steps["modules"].status == "succeeded"
        assert result.steps["modules"].calls == ()
        assert result.steps["modules"].output["content"]["name"] == SAVED_MODULES
        assert result.steps["modules"].input_hash == digest
        assert result.token_usage == 12
        logged = capsys.readouterr().out
        assert PROMPT_MARKER not in logged
        assert "llm_call" not in logged
        line = json.loads([item for item in logged.splitlines() if item.strip()][-1])
        assert line["event_type"] == "step_checkpoint"
        assert line["step"] == "modules"
        row = asyncio.run(_read_step(checkpoint_dsn, seed.job_id, "modules"))
        assert row["status"] == "succeeded"
        assert row["finished_at"] == FINISHED
        assert json.loads(row["output"])["content"]["name"] == SAVED_MODULES
    finally:
        asyncio.run(_cleanup(checkpoint_dsn, seed))


def test_db_changed_hash_and_failed_step_rerun_and_update_checkpoint(checkpoint_dsn: str) -> None:
    seed = asyncio.run(_seed(checkpoint_dsn))
    try:
        old_hash = canonical_input_hash(
            commit_sha=COMMIT,
            schema_name="modules",
            messages=(ChatMessage("user", "модули"),),
        )
        new_hash = canonical_input_hash(
            commit_sha=OTHER_COMMIT,
            schema_name="modules",
            messages=(ChatMessage("user", "модули"),),
        )
        api_hash = canonical_input_hash(
            commit_sha=COMMIT,
            schema_name="api",
            messages=(ChatMessage("user", "контракты"),),
        )
        asyncio.run(_insert_step(checkpoint_dsn, seed, _checkpoint("modules", old_hash, "старый")))
        asyncio.run(
            _insert_step(
                checkpoint_dsn,
                seed,
                _checkpoint("api", api_hash, "черновик", status="failed"),
                finished_at=FINISHED,
            )
        )
        script = Script([_chat(VALID_TEXT), _chat(VALID_TEXT)])
        result = _run(
            checkpoint_dsn,
            seed,
            script,
            [
                _plan("modules", OTHER_COMMIT, "модули"),
                _plan("api", COMMIT, "контракты"),
            ],
        )
        assert _schema_names(script.requests) == ["modules", "api"]
        assert result.steps["modules"].input_hash == new_hash
        assert result.steps["api"].status == "succeeded"
        assert result.steps["api"].error_code is None
        modules_row = asyncio.run(_read_step(checkpoint_dsn, seed.job_id, "modules"))
        api_row = asyncio.run(_read_step(checkpoint_dsn, seed.job_id, "api"))
        assert modules_row["status"] == "succeeded"
        assert modules_row["input_hash"] == new_hash
        assert json.loads(modules_row["output"])["content"] == VALID
        assert api_row["status"] == "succeeded"
        assert api_row["input_hash"] == api_hash
        assert api_row["error_code"] is None
        assert api_row["error_message"] is None
        assert json.loads(api_row["output"])["content"] == VALID
    finally:
        asyncio.run(_cleanup(checkpoint_dsn, seed))


async def _count_steps(dsn: str, job_id: str) -> int:
    connection = await asyncpg.connect(dsn)
    try:
        value = await connection.fetchval(
            f"SELECT count(*) FROM {SCHEMA_NAME}.job_step WHERE job_id = $1::uuid",
            job_id,
        )
    finally:
        await connection.close()
    return int(value)


async def _set_output(dsn: str, job_id: str, raw: str) -> None:
    connection = await asyncpg.connect(dsn)
    try:
        await connection.execute(
            f"""
            UPDATE {SCHEMA_NAME}.job_step
            SET output = $2::jsonb
            WHERE job_id = $1::uuid
            """,
            job_id,
            raw,
        )
    finally:
        await connection.close()
