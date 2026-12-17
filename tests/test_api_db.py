"""Шаг api в PostgreSQL. Клиент LLM заменен моком."""

from __future__ import annotations

import asyncio
import json
import os
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import uuid4

import asyncpg
import httpx
import pytest

from daas_analyzer.config import load_settings
from daas_analyzer.db.repo import ApiRepository, DatabaseUnreachable
from daas_analyzer.domain.errors import AnalyzerError
from daas_analyzer.domain.models import ApiOperationRecord, JobCheckpoint
from daas_analyzer.llm.client import LlmClient
from daas_analyzer.log import configure_logging
from daas_analyzer.parsers.treesitter import extract_source
from daas_analyzer.pipelines.steps.api import collect_api_input, execute_api

SCHEMA_NAME = "t_an_009"
COMMIT = "c" * 40
OTHER_COMMIT = "d" * 40
SECRET = "super-secret-llm-key"
MARKER = "contract-body-marker"
GO_ROUTE = """\
package main

import "net/http"

func main() {
    http.HandleFunc("/v1/orders", nil)
}
"""
RUST = 'fn main() {\n    println!("example.rs");\n}\n'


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
        self.job_id = str(uuid4())


@pytest.fixture(autouse=True)
def _bind_logs() -> None:
    configure_logging("info")


@pytest.fixture(scope="session")
def api_dsn() -> str:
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
        self.moment = datetime(2026, 12, 17, 13, 0, tzinfo=UTC)

    def __call__(self) -> datetime:
        current = self.moment
        self.moment = current + timedelta(seconds=1)
        return current


def _client(script: Script, *, ceiling: str = "150000", retries: str = "0") -> LlmClient:
    settings = load_settings(
        {
            "DAAS_ANALYZER_DATABASE_URL": (
                "postgres://daas_analyzer:change-me@postgres:5432/daas?sslmode=disable"
            ),
            "DAAS_RABBITMQ_URL": "amqp://daas:change-me@rabbitmq:5672/",
            "DAAS_LLM_PROVIDER": "mock",
            "DAAS_LLM_API_KEY": SECRET,
            "DAAS_LLM_MAX_RETRIES": retries,
            "DAAS_STEP_TOKEN_CEILING_API": ceiling,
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


def _error(status: int) -> httpx.Response:
    return httpx.Response(status, json={"error": {"message": "fail", "type": "api"}})


def _answer(method: str = "POST", path: str = "/v1/orders") -> dict[str, Any]:
    return {
        "operations": [
            {
                "kind": "http",
                "method": method,
                "path_or_name": path,
                "summary_ru": "Создать заказ.",
                "code_path": "README.md",
                "code_start": 1,
                "code_end": 12,
            }
        ],
        "contracts": [],
    }


def _checkout(root: Path) -> None:
    (root / "main.go").write_text(GO_ROUTE, encoding="utf-8")
    (root / "example.rs").write_text(RUST, encoding="utf-8")


def _run(
    dsn: str,
    seed: Seed,
    script: Script,
    checkout: Path,
    *,
    commit_sha: str = COMMIT,
    ceiling: str = "150000",
    token_usage: int = 0,
    clock: Clock | None = None,
) -> JobCheckpoint:
    source = collect_api_input(checkout, repo_path="", commit_sha=commit_sha)
    job = JobCheckpoint(
        job_id=seed.job_id,
        service_id=seed.service_id,
        status="running",
        attempt=1,
        token_usage=token_usage,
    )
    return execute_api(
        job,
        _client(script, ceiling=ceiling),
        _steps(dsn),
        ApiRepository(dsn, schema=SCHEMA_NAME),
        source,
        clock=clock or Clock(),
    )


def _steps(dsn: str) -> Any:
    from daas_analyzer.db.repo import JobStepRepository

    return JobStepRepository(dsn, schema=SCHEMA_NAME)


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
            DO $$
            BEGIN
              CREATE TYPE {SCHEMA_NAME}.contract_kind AS ENUM ('openapi', 'proto', 'asyncapi');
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
        await connection.execute(
            f"""
            CREATE TABLE IF NOT EXISTS {SCHEMA_NAME}.api_contract (
              id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
              service_id uuid NOT NULL REFERENCES {SCHEMA_NAME}.service (id) ON DELETE CASCADE,
              kind {SCHEMA_NAME}.contract_kind NOT NULL,
              name text NOT NULL,
              spec jsonb NOT NULL,
              commit_sha text,
              UNIQUE (service_id, kind, name)
            )
            """
        )
        await connection.execute(
            f"""
            CREATE TABLE IF NOT EXISTS {SCHEMA_NAME}.api_operation (
              id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
              service_id uuid NOT NULL REFERENCES {SCHEMA_NAME}.service (id) ON DELETE CASCADE,
              contract_id uuid REFERENCES {SCHEMA_NAME}.api_contract (id) ON DELETE SET NULL,
              kind {SCHEMA_NAME}.contract_kind NOT NULL,
              method text NOT NULL,
              path_or_name text NOT NULL,
              summary text NOT NULL DEFAULT '',
              code_path text,
              code_start integer,
              code_end integer,
              UNIQUE (service_id, kind, method, path_or_name),
              CONSTRAINT api_operation_lines_chk CHECK (
                (code_start IS NULL AND code_end IS NULL)
                OR (code_start >= 1 AND code_end >= code_start)
              )
            )
            """
        )
    finally:
        await connection.close()


async def _seed(dsn: str) -> Seed:
    seed = Seed()
    slug = "a" + seed.org_id.replace("-", "")[:12]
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
            f"DELETE FROM {SCHEMA_NAME}.api_operation WHERE service_id = $1::uuid",
            seed.service_id,
        )
        await connection.execute(
            f"DELETE FROM {SCHEMA_NAME}.api_contract WHERE service_id = $1::uuid",
            seed.service_id,
        )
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


async def _operations(dsn: str, service_id: str) -> list[asyncpg.Record]:
    connection = await asyncpg.connect(dsn)
    try:
        rows = await connection.fetch(
            f"""
            SELECT operation.kind::text AS kind,
                   operation.method,
                   operation.path_or_name,
                   operation.summary,
                   operation.code_path,
                   operation.code_start,
                   operation.code_end,
                   contract.name AS contract_name,
                   contract.spec AS spec
            FROM {SCHEMA_NAME}.api_operation AS operation
            LEFT JOIN {SCHEMA_NAME}.api_contract AS contract
              ON contract.id = operation.contract_id
            WHERE operation.service_id = $1::uuid
            ORDER BY operation.method, operation.path_or_name
            """,
            service_id,
        )
    finally:
        await connection.close()
    return list(rows)


async def _contracts(dsn: str, service_id: str) -> list[asyncpg.Record]:
    connection = await asyncpg.connect(dsn)
    try:
        rows = await connection.fetch(
            f"""
            SELECT kind::text AS kind, name, spec, commit_sha
            FROM {SCHEMA_NAME}.api_contract
            WHERE service_id = $1::uuid
            ORDER BY name
            """,
            service_id,
        )
    finally:
        await connection.close()
    return list(rows)


async def _step(dsn: str, job_id: str) -> asyncpg.Record:
    connection = await asyncpg.connect(dsn)
    try:
        row = await connection.fetchrow(
            f"""
            SELECT status::text AS status, input_hash, output, error_code,
                   token_usage, started_at, finished_at
            FROM {SCHEMA_NAME}.job_step
            WHERE job_id = $1::uuid AND step_code = 'api'::{SCHEMA_NAME}.step_code
            """,
            job_id,
        )
    finally:
        await connection.close()
    assert row is not None
    return row


def test_repository_rejects_unsafe_schema_name() -> None:
    with pytest.raises(ValueError, match="Имя схемы операций недопустимо"):
        ApiRepository(database_url(), schema="t_an_009;drop")


def test_repository_hides_dsn_when_database_is_down() -> None:
    repo = ApiRepository("postgresql://daas:change-me@127.0.0.1:1/daas")
    with pytest.raises(DatabaseUnreachable) as exc:
        repo.replace(
            "00000000-0000-4000-8000-000000000911",
            commit_sha=COMMIT,
            contracts=(),
            operations=(),
        )
    assert str(exc.value) == "Не удалось подключиться к базе"
    assert "change-me" not in str(exc.value)
    assert "127.0.0.1" not in str(exc.value)


def test_ac_analyzer_003_go_route_code_path_and_unparsed_rs(
    api_dsn: str,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    seed = asyncio.run(_seed(api_dsn))
    try:
        _checkout(tmp_path)
        route = next(
            symbol for symbol in extract_source(tmp_path).symbols if symbol.kind == "route"
        )
        script = Script([_chat(_answer())])
        clock = Clock()
        result = _run(api_dsn, seed, script, tmp_path, clock=clock)
        captured = capsys.readouterr().out
        assert result.error_code is None
        assert result.steps["api"].status == "succeeded"
        rows = asyncio.run(_operations(api_dsn, seed.service_id))
        assert len(rows) == 1
        assert rows[0]["kind"] == "openapi"
        assert rows[0]["method"] == "POST"
        assert rows[0]["path_or_name"] == "/v1/orders"
        assert rows[0]["summary"] == "Создать заказ."
        assert rows[0]["code_path"] == route.path == "main.go"
        assert rows[0]["code_start"] == route.start_line
        assert rows[0]["code_end"] == route.end_line
        assert rows[0]["contract_name"] is None
        entered = json.loads(script.requests[0].content.decode("utf-8"))
        user = json.loads(entered["messages"][1]["content"])
        rust = next(
            item for item in user["input"]["unparsed_files"] if item["path"] == "example.rs"
        )
        assert "example.rs" in rust["text"]
        assert script.requests[0].headers["x-daas-model-role"] == "ANALYSIS"
        assert entered["response_format"]["json_schema"]["name"] == "api"
        assert RUST not in captured
        assert SECRET not in captured
        step = asyncio.run(_step(api_dsn, seed.job_id))
        assert step["status"] == "succeeded"
        assert step["error_code"] is None
        started = step["started_at"]
        finished = step["finished_at"]

        second = _run(api_dsn, seed, Script([]), tmp_path, clock=Clock())
        assert second.steps["api"].status == "succeeded"
        assert second.token_usage == 0
        again = asyncio.run(_operations(api_dsn, seed.service_id))
        assert len(again) == 1
        assert again[0]["code_path"] == "main.go"
        kept = asyncio.run(_step(api_dsn, seed.job_id))
        assert kept["started_at"] == started
        assert kept["finished_at"] == finished
        assert kept["input_hash"] == step["input_hash"]
    finally:
        asyncio.run(_cleanup(api_dsn, seed))


def test_contract_spec_is_stored_without_entering_the_prompt(
    api_dsn: str,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    seed = asyncio.run(_seed(api_dsn))
    try:
        _checkout(tmp_path)
        (tmp_path / "api").mkdir()
        spec = (
            "openapi: 3.0.3\n"
            "info:\n"
            f"  description: {MARKER}\n"
            "paths:\n"
            "  /v1/orders:\n"
            "    post: {}\n"
        )
        (tmp_path / "api" / "openapi.yaml").write_text(spec, encoding="utf-8")
        script = Script([_chat(_answer())])
        _run(api_dsn, seed, script, tmp_path)
        captured = capsys.readouterr().out
        request = script.requests[0].content.decode("utf-8")
        assert MARKER not in request
        assert MARKER not in captured
        step = asyncio.run(_step(api_dsn, seed.job_id))
        assert MARKER not in json.dumps(step["output"], ensure_ascii=False)
        contracts = asyncio.run(_contracts(api_dsn, seed.service_id))
        assert len(contracts) == 1
        assert contracts[0]["kind"] == "openapi"
        assert contracts[0]["name"] == "api/openapi.yaml"
        assert contracts[0]["commit_sha"] == COMMIT
        spec = contracts[0]["spec"]
        if isinstance(spec, str):
            spec = json.loads(spec)
        assert spec["info"]["description"] == MARKER
        rows = asyncio.run(_operations(api_dsn, seed.service_id))
        assert rows[0]["contract_name"] == "api/openapi.yaml"
        assert rows[0]["code_path"] == "main.go"
    finally:
        asyncio.run(_cleanup(api_dsn, seed))


def test_failed_schema_auth_and_transport_do_not_write_rows(
    api_dsn: str,
    tmp_path: Path,
) -> None:
    seed = asyncio.run(_seed(api_dsn))
    try:
        _checkout(tmp_path)
        broken: dict[str, Any] = {"operations": []}
        schema_failed = _run(api_dsn, seed, Script([_chat(broken), _chat(broken)]), tmp_path)
        assert schema_failed.error_code == "LLM_SCHEMA"
        assert schema_failed.attempt == 1
        assert asyncio.run(_operations(api_dsn, seed.service_id)) == []
        assert asyncio.run(_step(api_dsn, seed.job_id))["status"] == "failed"

        auth = _run(api_dsn, seed, Script([_error(401), _chat(_answer())]), tmp_path)
        assert auth.error_code == "LLM_AUTH"
        assert auth.attempt == 1
        assert asyncio.run(_operations(api_dsn, seed.service_id)) == []

        transport = _run(api_dsn, seed, Script([_error(500), _error(500)]), tmp_path)
        assert transport.error_code == "LLM_TRANSPORT"
        assert transport.status == "queued"
        assert transport.attempt == 2
        assert asyncio.run(_operations(api_dsn, seed.service_id)) == []
    finally:
        asyncio.run(_cleanup(api_dsn, seed))


def test_ceiling_and_budget_keep_previous_rows(api_dsn: str, tmp_path: Path) -> None:
    seed = asyncio.run(_seed(api_dsn))
    try:
        _checkout(tmp_path)
        done = _run(api_dsn, seed, Script([_chat(_answer())]), tmp_path)
        assert done.steps["api"].status == "succeeded"
        ceiling = _run(
            api_dsn,
            seed,
            Script([_chat(_answer(method="GET", path="/v1/orders"))]),
            tmp_path,
            commit_sha=OTHER_COMMIT,
            ceiling="2",
        )
        assert ceiling.error_code == "STEP_TOKEN_CEILING"
        assert ceiling.attempt == 1
        rows = asyncio.run(_operations(api_dsn, seed.service_id))
        assert [row["method"] for row in rows] == ["POST"]
        budget = _run(
            api_dsn,
            seed,
            Script([_chat(_answer())]),
            tmp_path,
            token_usage=1_000_000,
        )
        assert budget.error_code == "TOKEN_BUDGET_EXCEEDED"
        assert budget.attempt == 1
        assert [row["method"] for row in asyncio.run(_operations(api_dsn, seed.service_id))] == [
            "POST"
        ]
    finally:
        asyncio.run(_cleanup(api_dsn, seed))


def test_new_commit_replaces_operations(api_dsn: str, tmp_path: Path) -> None:
    seed = asyncio.run(_seed(api_dsn))
    try:
        _checkout(tmp_path)
        (tmp_path / "health.go").write_text(
            """\
package health

import "github.com/gin-gonic/gin"

func routes() {
    r.GET("/health", nil)
}
""",
            encoding="utf-8",
        )
        _run(api_dsn, seed, Script([_chat(_answer())]), tmp_path)
        _run(
            api_dsn,
            seed,
            Script(
                [
                    _chat(
                        {
                            "operations": [
                                {
                                    "kind": "http",
                                    "method": "GET",
                                    "path_or_name": "/health",
                                    "summary_ru": "Проверка живости.",
                                }
                            ],
                            "contracts": [],
                        }
                    )
                ]
            ),
            tmp_path,
            commit_sha=OTHER_COMMIT,
        )
        rows = asyncio.run(_operations(api_dsn, seed.service_id))
        assert [(row["method"], row["path_or_name"], row["code_path"]) for row in rows] == [
            ("GET", "/health", "health.go")
        ]
    finally:
        asyncio.run(_cleanup(api_dsn, seed))


def test_replace_rolls_back_invalid_lines(api_dsn: str, tmp_path: Path) -> None:
    seed = asyncio.run(_seed(api_dsn))
    try:
        _checkout(tmp_path)
        _run(api_dsn, seed, Script([_chat(_answer())]), tmp_path)
        before = asyncio.run(_operations(api_dsn, seed.service_id))
        bad = ApiOperationRecord(
            kind="openapi",
            method="GET",
            path_or_name="/v1/orders",
            summary="Чужая строка.",
            code_path="main.go",
            code_start=0,
            code_end=1,
            contract_kind=None,
            contract_name=None,
        )
        with pytest.raises(AnalyzerError) as exc:
            ApiRepository(api_dsn, schema=SCHEMA_NAME).replace(
                seed.service_id,
                commit_sha=COMMIT,
                contracts=(),
                operations=(bad,),
            )
        assert exc.value.code == "UNHANDLED"
        assert exc.value.message == "Не удалось записать операции API"
        assert "change-me" not in str(exc.value)
        after = asyncio.run(_operations(api_dsn, seed.service_id))
        assert [(row["method"], row["code_path"]) for row in after] == [
            (row["method"], row["code_path"]) for row in before
        ]
    finally:
        asyncio.run(_cleanup(api_dsn, seed))
