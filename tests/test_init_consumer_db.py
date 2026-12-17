"""Интеграция потребителя init с PostgreSQL. RabbitMQ и core заменены двойниками."""

from __future__ import annotations

import asyncio
import json
import os
from collections.abc import Mapping
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from uuid import uuid4

import asyncpg
import httpx
import pytest
from test_git_prepare import base_url, core_token, fixture_server, write_recording_git

from daas_analyzer.config import Settings, load_settings
from daas_analyzer.db.repo import JobRunRepository
from daas_analyzer.domain.models import InitMessage
from daas_analyzer.llm.client import ChatMessage, LlmClient
from daas_analyzer.log import configure_logging
from daas_analyzer.mq.consumer import InitConsumer
from daas_analyzer.pipelines.init import run_init_job

SCHEMA = "t_an_013"
NOW = datetime(2026, 12, 17, 12, 0, tzinfo=UTC)
SCHEMA_OBJECT: dict[str, Any] = {"type": "object"}


def database_url() -> str:
    return os.environ.get(
        "DAAS_TEST_DATABASE_URL",
        "postgresql://daas:change-me@127.0.0.1:5432/daas",
    )


class Delivery:
    def __init__(self, body: bytes) -> None:
        self.body = body
        self.acked = False

    def ack(self) -> None:
        self.acked = True


class Seed:
    def __init__(self) -> None:
        self.org_id = str(uuid4())
        self.tenant_id = str(uuid4())
        self.service_id = str(uuid4())
        self.job_id = str(uuid4())
        self.trace_id = "trace-db"


def settings_for(**extra: str) -> Settings:
    env = {
        "DAAS_ANALYZER_DATABASE_URL": database_url(),
        "DAAS_RABBITMQ_URL": "amqp://daas:change-me@rabbitmq:5672/",
        "DAAS_LLM_PROVIDER": "mock",
    }
    env.update(extra)
    return load_settings(env)


def message_body(seed: Seed, attempt: int = 1) -> bytes:
    return json.dumps(
        {
            "job_id": seed.job_id,
            "service_id": seed.service_id,
            "tenant_id": seed.tenant_id,
            "kind": "init",
            "attempt": attempt,
            "trace_id": seed.trace_id,
        }
    ).encode()


@pytest.fixture(autouse=True)
def _logs() -> None:
    configure_logging("info")


@pytest.fixture(scope="session")
def dsn() -> str:
    url = database_url()
    asyncio.run(_prepare(url))
    return url


def test_ac_analyzer_018_db_heartbeat_ignores_terminal_status(dsn: str) -> None:
    seed = asyncio.run(_seed(dsn))
    try:
        repo = JobRunRepository(dsn, schema=SCHEMA)
        claim = repo.begin(
            seed.job_id,
            NOW,
            service_id=seed.service_id,
            tenant_id=seed.tenant_id,
            kind="init",
        )
        assert claim.run is True
        assert claim.ack is True
        assert repo.write_heartbeat(seed.job_id, NOW) is True
        asyncio.run(_set_status(dsn, seed.job_id, "failed"))
        assert repo.write_heartbeat(seed.job_id, NOW) is False
        asyncio.run(_set_status(dsn, seed.job_id, "cancelled"))
        assert repo.write_heartbeat(seed.job_id, NOW) is False
        row = asyncio.run(_job(dsn, seed.job_id))
        assert row["status"] == "cancelled"
        assert row["attempt"] == 1
    finally:
        asyncio.run(_cleanup(dsn, seed))


def test_ac_analyzer_017_db_bridge_ack_before_waiting_llm(dsn: str) -> None:
    seed = asyncio.run(_seed(dsn))
    seen: dict[str, object] = {}
    delivery = Delivery(message_body(seed))

    def transport(request: httpx.Request) -> httpx.Response:
        del request
        row = asyncio.run(_job(dsn, seed.job_id))
        step = asyncio.run(_step(dsn, seed.job_id, "project_map"))
        seen["acked"] = delivery.acked
        seen["status"] = row["status"]
        seen["heartbeat"] = row["heartbeat_at"]
        seen["step"] = None if step is None else step["status"]
        return httpx.Response(
            200,
            json={"choices": [{"message": {"role": "assistant", "content": "{}"}}]},
        )

    client = LlmClient(
        settings_for(DAAS_LLM_PROVIDER="bridge"),
        transport=httpx.MockTransport(transport),
        sleep=lambda _seconds: None,
        rng=lambda: 0.0,
    )
    repo = JobRunRepository(dsn, schema=SCHEMA)

    def work(_message: InitMessage, _session: Any) -> None:
        client.complete(
            role="analysis",
            messages=(ChatMessage("user", "карта"),),
            schema_name="project_map",
            schema=SCHEMA_OBJECT,
        )

    consumer = InitConsumer(
        repo,
        settings_for(DAAS_LLM_PROVIDER="bridge"),
        work,
        llm=client,
        clock=lambda: NOW,
        heartbeat_sec=30,
    )
    try:
        consumer.handle(delivery)
        assert seen["acked"] is True
        assert seen["status"] == "waiting_llm"
        assert seen["heartbeat"] is not None
        assert seen["step"] == "running"
        assert seen["step"] != "succeeded"
        waiting = [
            row
            for row in asyncio.run(_outbox(dsn, seed.job_id))
            if row["sse_event"] == "job.waiting_llm"
        ]
        assert len(waiting) == 1
        assert waiting[0]["state"] == "published"
        assert _payload(waiting[0])["step_code"] == "project_map"
    finally:
        consumer.stop()
        asyncio.run(_cleanup(dsn, seed))


def test_ac_analyzer_048_db_git_timeout_and_auth(
    dsn: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    record = tmp_path / "record.json"
    git_bin = write_recording_git(tmp_path / "bin")
    monkeypatch.setenv("GIT_RECORD", str(record))
    monkeypatch.setenv("GIT_SLEEP", "1")
    seed = asyncio.run(_seed(dsn, repo_url="file:///demo/a-checkout"))
    try:
        with fixture_server(core_token(None)) as core:
            delivery = _run_git(dsn, seed, tmp_path, git_bin, base_url(core), timeout="1")
        assert delivery.acked is True
        row = asyncio.run(_job(dsn, seed.job_id))
        assert row["status"] == "queued"
        assert row["attempt"] == 2
        assert row["error_code"] == "GIT_CLONE"
        broker = _broker(asyncio.run(_outbox(dsn, seed.job_id)))
        assert broker["exchange"] == "daas.retry"
        assert broker["routing_key"] == "job.init"
        assert broker["expiration_ms"] == 10000
        assert _payload(broker)["attempt"] == 2
    finally:
        asyncio.run(_cleanup(dsn, seed))

    auth = asyncio.run(_seed(dsn))
    try:
        script = tmp_path / "auth-git"
        source = Path(__file__).resolve().parents[1] / "testdata" / "git-reject-auth"
        script.write_text(source.read_text(encoding="utf-8"), encoding="utf-8")
        script.chmod(0o755)
        with fixture_server(core_token(None)) as core:
            _run_git(dsn, auth, tmp_path, script, base_url(core), timeout="60")
        row = asyncio.run(_job(dsn, auth.job_id))
        assert row["status"] == "failed"
        assert row["attempt"] == 1
        assert row["error_code"] == "GIT_AUTH"
        broker = _broker(asyncio.run(_outbox(dsn, auth.job_id)))
        assert broker["exchange"] == "daas.dlx"
        assert broker["routing_key"] == "dlq.job"
        failed = [
            item
            for item in asyncio.run(_outbox(dsn, auth.job_id))
            if item["sse_event"] == "job.failed"
        ]
        assert _payload(failed[0])["error_code"] == "GIT_AUTH"
    finally:
        asyncio.run(_cleanup(dsn, auth))


def test_ac_analyzer_050_db_dim_and_unhandled(dsn: str) -> None:
    seed = asyncio.run(_seed(dsn))
    vector = [0.5] * 768

    def transport(request: httpx.Request) -> httpx.Response:
        del request
        return httpx.Response(200, json={"data": [{"embedding": vector, "index": 0}]})

    client = LlmClient(
        settings_for(
            DAAS_LLM_PROVIDER="real",
            DAAS_LLM_API_KEY="sample-key",
            DAAS_LLM_BASE_URL="http://llm.test/v1",
            DAAS_LLM_RPM="10",
        ),
        transport=httpx.MockTransport(transport),
        sleep=lambda _seconds: None,
        rng=lambda: 0.0,
    )
    repo = JobRunRepository(dsn, schema=SCHEMA)

    def work(_message: InitMessage, session: Any) -> None:
        assert session.acked
        client.embed("фраза")

    consumer = InitConsumer(repo, settings_for(), work, llm=client, clock=lambda: NOW)
    try:
        consumer.handle(Delivery(message_body(seed)))
        row = asyncio.run(_job(dsn, seed.job_id))
        assert row["status"] == "failed"
        assert row["error_code"] == "EMBEDDING_DIM_MISMATCH"
        assert row["attempt"] == 1
        broker = _broker(asyncio.run(_outbox(dsn, seed.job_id)))
        assert broker["routing_key"] == "dlq.job"
        assert "0.5" not in json.dumps(_payload(broker))
    finally:
        consumer.stop()
        asyncio.run(_cleanup(dsn, seed))

    other = asyncio.run(_seed(dsn))
    try:
        plain = JobRunRepository(dsn, schema=SCHEMA)

        def explode(_message: InitMessage, _session: Any) -> None:
            raise RuntimeError("sample-key")

        InitConsumer(plain, settings_for(), explode, clock=lambda: NOW).handle(
            Delivery(message_body(other))
        )
        row = asyncio.run(_job(dsn, other.job_id))
        assert row["status"] == "queued"
        assert row["error_code"] == "UNHANDLED"
        assert row["attempt"] == 2
        assert "sample-key" not in (row["error_message"] or "")
        broker = _broker(asyncio.run(_outbox(dsn, other.job_id)))
        assert broker["exchange"] == "daas.retry"
    finally:
        asyncio.run(_cleanup(dsn, other))


def test_ac_analyzer_051_db_core_errors_do_not_clone(
    dsn: str,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    record = tmp_path / "record.json"
    git_bin = write_recording_git(tmp_path / "bin")
    monkeypatch.setenv("GIT_RECORD", str(record))
    configured = settings_for(DAAS_GIT_DEPLOY_TOKEN="Bearer deploy-secret-value")

    def once(status: int) -> tuple[Seed, dict[str, Any]]:
        seed = asyncio.run(_seed(dsn))
        with fixture_server(core_token(None, status=status)) as core:
            _run_git(
                dsn,
                seed,
                tmp_path,
                git_bin,
                base_url(core),
                timeout="60",
                settings=configured,
            )
        return seed, asyncio.run(_job(dsn, seed.job_id))

    temporary, row = once(500)
    try:
        assert not record.exists()
        assert row["status"] == "queued"
        assert row["error_code"] == "GIT_CREDENTIAL"
        assert row["attempt"] == 2
        assert _broker(asyncio.run(_outbox(dsn, temporary.job_id)))["exchange"] == "daas.retry"
    finally:
        asyncio.run(_cleanup(dsn, temporary))

    permanent, failed = once(404)
    try:
        assert not record.exists()
        assert failed["status"] == "failed"
        assert failed["error_code"] == "GIT_CREDENTIAL"
        assert failed["attempt"] == 1
        assert _broker(asyncio.run(_outbox(dsn, permanent.job_id)))["routing_key"] == "dlq.job"
    finally:
        asyncio.run(_cleanup(dsn, permanent))


def test_running_redelivery_refreshes_heartbeat_without_new_attempt(dsn: str) -> None:
    seed = asyncio.run(_seed(dsn, status="running"))
    try:
        repo = JobRunRepository(dsn, schema=SCHEMA)
        claim = repo.begin(
            seed.job_id,
            NOW,
            service_id=seed.service_id,
            tenant_id=seed.tenant_id,
            kind="init",
        )
        assert claim.run is True
        assert claim.ack is True
        assert claim.status == "running"
        row = asyncio.run(_job(dsn, seed.job_id))
        assert row["status"] == "running"
        assert row["attempt"] == 1
        assert row["heartbeat_at"] is not None
        started = [
            item
            for item in asyncio.run(_outbox(dsn, seed.job_id))
            if item["sse_event"] == "job.started"
        ]
        assert started == []
    finally:
        asyncio.run(_cleanup(dsn, seed))


def test_cancelled_row_is_not_rewritten(dsn: str) -> None:
    seed = asyncio.run(_seed(dsn, status="cancelled"))
    try:
        repo = JobRunRepository(dsn, schema=SCHEMA)
        called = False

        def work(_message: InitMessage, _session: Any) -> None:
            nonlocal called
            called = True

        delivery = Delivery(message_body(seed))
        InitConsumer(repo, settings_for(), work, clock=lambda: NOW).handle(delivery)
        assert delivery.acked is True
        assert called is False
        row = asyncio.run(_job(dsn, seed.job_id))
        assert row["status"] == "cancelled"
        assert row["heartbeat_at"] is None
        assert asyncio.run(_outbox(dsn, seed.job_id)) == []
    finally:
        asyncio.run(_cleanup(dsn, seed))


def _run_git(
    dsn: str,
    seed: Seed,
    tmp_path: Path,
    git_bin: Path,
    core_url: str,
    *,
    timeout: str,
    settings: Settings | None = None,
) -> Delivery:
    configured = (
        settings if settings is not None else settings_for(DAAS_GIT_HTTP_TIMEOUT_SEC=timeout)
    )
    repo = JobRunRepository(dsn, schema=SCHEMA)

    def work(message: InitMessage, session: Any) -> None:
        run_init_job(
            message,
            session,
            settings=configured,
            core_url=core_url,
            git_bin=str(git_bin),
            checkout_root=tmp_path / seed.job_id,
        )

    consumer = InitConsumer(repo, configured, work, clock=lambda: NOW, heartbeat_sec=30)
    delivery = Delivery(message_body(seed))
    try:
        consumer.handle(delivery)
    finally:
        consumer.stop()
    return delivery


def _payload(row: Mapping[str, Any]) -> dict[str, Any]:
    value = row["payload"]
    if isinstance(value, str):
        parsed = json.loads(value)
    else:
        parsed = value
    assert isinstance(parsed, dict)
    return parsed


def _broker(rows: list[dict[str, Any]]) -> dict[str, Any]:
    found = [row for row in rows if row["routing_key"] is not None]
    assert len(found) == 1
    return found[0]


async def _prepare(dsn: str) -> None:
    connection = await asyncpg.connect(dsn)
    try:
        await connection.execute(f"DROP SCHEMA IF EXISTS {SCHEMA} CASCADE")
        await connection.execute(f"CREATE SCHEMA {SCHEMA}")
        await connection.execute(
            f"""
            CREATE TYPE {SCHEMA}.job_status AS ENUM (
              'batching', 'queued', 'running', 'waiting_llm', 'succeeded', 'failed', 'cancelled'
            )
            """
        )
        await connection.execute(
            f"""
            CREATE TYPE {SCHEMA}.step_status AS ENUM (
              'pending', 'running', 'succeeded', 'failed', 'skipped'
            )
            """
        )
        await connection.execute(
            f"""
            CREATE TYPE {SCHEMA}.step_code AS ENUM (
              'project_map', 'modules', 'api', 'integrations', 'documentation', 'chunks'
            )
            """
        )
        await connection.execute(
            f"""
            CREATE TYPE {SCHEMA}.outbox_state AS ENUM ('pending', 'published', 'failed')
            """
        )
        await connection.execute(
            f"""
            CREATE TABLE {SCHEMA}.organization (
              id uuid PRIMARY KEY,
              slug text NOT NULL UNIQUE,
              name text NOT NULL
            )
            """
        )
        await connection.execute(
            f"""
            CREATE TABLE {SCHEMA}.tenant (
              id uuid PRIMARY KEY,
              org_id uuid NOT NULL REFERENCES {SCHEMA}.organization (id),
              name text NOT NULL
            )
            """
        )
        await connection.execute(
            f"""
            CREATE TABLE {SCHEMA}.service (
              id uuid PRIMARY KEY,
              tenant_id uuid NOT NULL REFERENCES {SCHEMA}.tenant (id),
              name text NOT NULL,
              repo_url text NOT NULL,
              repo_path text NOT NULL DEFAULT '',
              target_branch text NOT NULL DEFAULT '',
              target_branch_source text NOT NULL DEFAULT 'default'
            )
            """
        )
        await connection.execute(
            f"""
            CREATE TABLE {SCHEMA}.job (
              id uuid PRIMARY KEY,
              service_id uuid NOT NULL REFERENCES {SCHEMA}.service (id),
              kind text NOT NULL,
              status {SCHEMA}.job_status NOT NULL,
              attempt integer NOT NULL DEFAULT 1 CHECK (attempt >= 1 AND attempt <= 5),
              heartbeat_at timestamptz,
              error_code text,
              error_message text,
              token_usage integer NOT NULL DEFAULT 0,
              started_at timestamptz,
              finished_at timestamptz
            )
            """
        )
        await connection.execute(
            f"""
            CREATE TABLE {SCHEMA}.job_step (
              id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
              job_id uuid NOT NULL REFERENCES {SCHEMA}.job (id) ON DELETE CASCADE,
              service_id uuid NOT NULL REFERENCES {SCHEMA}.service (id),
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
            """
        )
        await connection.execute(
            f"""
            CREATE TABLE {SCHEMA}.outbox (
              id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
              exchange text,
              routing_key text,
              sse_event text,
              expiration_ms integer,
              aggregate_type text NOT NULL,
              aggregate_id uuid NOT NULL,
              payload jsonb NOT NULL,
              tenant_id uuid,
              service_id uuid,
              state {SCHEMA}.outbox_state NOT NULL DEFAULT 'pending',
              attempts integer NOT NULL DEFAULT 0,
              available_at timestamptz NOT NULL DEFAULT now(),
              created_at timestamptz NOT NULL DEFAULT now(),
              published_at timestamptz,
              CONSTRAINT outbox_shape_chk CHECK (
                (
                  routing_key IS NOT NULL
                  AND sse_event IS NULL
                  AND exchange IN ('daas.jobs', 'daas.retry', 'daas.dlx')
                )
                OR (
                  routing_key IS NULL
                  AND sse_event IS NOT NULL
                  AND exchange IS NULL
                  AND expiration_ms IS NULL
                  AND state = 'published'
                )
              ),
              CONSTRAINT outbox_routing_key_chk CHECK (
                routing_key IS NULL OR routing_key IN (
                  'job.init', 'job.update', 'job.reanalyze', 'job.diagnose',
                  'job.index', 'job.resolve', 'dlq.job'
                )
              ),
              CONSTRAINT outbox_sse_event_chk CHECK (
                sse_event IS NULL OR sse_event IN (
                  'job.queued', 'job.started', 'job.step.completed', 'job.waiting_llm',
                  'job.succeeded', 'job.failed', 'doc.section.updated', 'graph.changed',
                  'index.completed', 'resolver.stub.replaced'
                )
              ),
              CONSTRAINT outbox_expiration_chk CHECK (
                (
                  exchange = 'daas.retry'
                  AND expiration_ms IN (10000, 30000, 120000, 600000)
                  AND routing_key <> 'dlq.job'
                )
                OR (exchange = 'daas.dlx' AND routing_key = 'dlq.job' AND expiration_ms IS NULL)
                OR (
                  exchange = 'daas.jobs'
                  AND expiration_ms IS NULL
                  AND routing_key <> 'dlq.job'
                )
                OR (exchange IS NULL AND expiration_ms IS NULL)
              )
            )
            """
        )
    finally:
        await connection.close()


async def _seed(
    dsn: str, *, repo_url: str = "https://github.com/example/archived-demo", status: str = "queued"
) -> Seed:
    seed = Seed()
    slug = seed.org_id.replace("-", "")[:12]
    connection = await asyncpg.connect(dsn)
    try:
        await connection.execute(f"SET search_path TO {SCHEMA}")
        await connection.execute(
            "INSERT INTO organization (id, slug, name) VALUES ($1::uuid, $2, 'org')",
            seed.org_id,
            slug,
        )
        await connection.execute(
            "INSERT INTO tenant (id, org_id, name) VALUES ($1::uuid, $2::uuid, 'tenant')",
            seed.tenant_id,
            seed.org_id,
        )
        await connection.execute(
            """
            INSERT INTO service (
              id, tenant_id, name, repo_url, repo_path, target_branch, target_branch_source
            )
            VALUES ($1::uuid, $2::uuid, $3, $4, '', 'main', 'explicit')
            """,
            seed.service_id,
            seed.tenant_id,
            slug,
            repo_url,
        )
        await connection.execute(
            """
            INSERT INTO job (id, service_id, kind, status, attempt)
            VALUES ($1::uuid, $2::uuid, 'init', $3::job_status, 1)
            """,
            seed.job_id,
            seed.service_id,
            status,
        )
    finally:
        await connection.close()
    return seed


async def _cleanup(dsn: str, seed: Seed) -> None:
    connection = await asyncpg.connect(dsn)
    try:
        await connection.execute(f"SET search_path TO {SCHEMA}")
        await connection.execute("DELETE FROM outbox WHERE aggregate_id = $1::uuid", seed.job_id)
        await connection.execute("DELETE FROM job WHERE id = $1::uuid", seed.job_id)
        await connection.execute("DELETE FROM service WHERE id = $1::uuid", seed.service_id)
        await connection.execute("DELETE FROM tenant WHERE id = $1::uuid", seed.tenant_id)
        await connection.execute("DELETE FROM organization WHERE id = $1::uuid", seed.org_id)
    finally:
        await connection.close()


async def _set_status(dsn: str, job_id: str, status: str) -> None:
    connection = await asyncpg.connect(dsn)
    try:
        await connection.execute(f"SET search_path TO {SCHEMA}")
        await connection.execute(
            "UPDATE job SET status = $2::job_status WHERE id = $1::uuid",
            job_id,
            status,
        )
    finally:
        await connection.close()


async def _job(dsn: str, job_id: str) -> dict[str, Any]:
    connection = await asyncpg.connect(dsn)
    try:
        await connection.execute(f"SET search_path TO {SCHEMA}")
        row = await connection.fetchrow(
            """
            SELECT status::text AS status, attempt, error_code, error_message, heartbeat_at
            FROM job WHERE id = $1::uuid
            """,
            job_id,
        )
    finally:
        await connection.close()
    assert row is not None
    return dict(row)


async def _step(dsn: str, job_id: str, step_code: str) -> dict[str, Any] | None:
    connection = await asyncpg.connect(dsn)
    try:
        await connection.execute(f"SET search_path TO {SCHEMA}")
        row = await connection.fetchrow(
            """
            SELECT status::text AS status
            FROM job_step
            WHERE job_id = $1::uuid AND step_code = $2::step_code
            """,
            job_id,
            step_code,
        )
    finally:
        await connection.close()
    if row is None:
        return None
    return dict(row)


async def _outbox(dsn: str, job_id: str) -> list[dict[str, Any]]:
    connection = await asyncpg.connect(dsn)
    try:
        await connection.execute(f"SET search_path TO {SCHEMA}")
        rows = await connection.fetch(
            """
            SELECT exchange, routing_key, sse_event, expiration_ms, payload, state::text AS state
            FROM outbox
            WHERE aggregate_id = $1::uuid
            ORDER BY id
            """,
            job_id,
        )
    finally:
        await connection.close()
    return [dict(row) for row in rows]
