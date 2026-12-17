"""Шаг integrations в PostgreSQL. Модель заменена скриптом HTTP."""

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
from daas_analyzer.db.repo import DatabaseUnreachable, JobStepRepository, PassportRepository
from daas_analyzer.domain.models import IntegrationSnapshot, JobCheckpoint
from daas_analyzer.llm.client import LlmClient
from daas_analyzer.log import configure_logging
from daas_analyzer.pipelines.steps.documentation import save_documentation_section
from daas_analyzer.pipelines.steps.integrations import IntegrationRequest, run_integrations
from daas_analyzer.pipelines.update import run_update

SCHEMA = "t_an_010"
COMMIT = "c" * 40
OTHER_COMMIT = "d" * 40
USAGE = {"prompt_tokens": 1, "completion_tokens": 2, "total_tokens": 3}
SECRET_URL = "postgres://user:secret@host/checkout"
SECRET_TOKEN = "super-secret-token"
FIXED_SECRET = "секрет, значение не сохраняется"
BROKEN_MERMAID = (
    "# Обзор\n\n```mermaid\nflowchart LR\n  A -->\n```\n\nРаздел сохраняется целиком.\n"
)
_ROOT = Path(__file__).resolve().parents[1]
EXAMPLE = json.loads((_ROOT / "testdata/integrations.json").read_text(encoding="utf-8"))
INVENTORY = json.loads((_ROOT / "testdata/inventory_integrations.json").read_text(encoding="utf-8"))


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


@pytest.fixture
def seed(passport_dsn: str) -> Iterator[Seed]:
    created = asyncio.run(_seed(passport_dsn, "checkout"))
    try:
        yield created
    finally:
        asyncio.run(_cleanup(passport_dsn, created))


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
        "DAAS_LLM_MAX_RETRIES": "3",
    }
    data.update(env)
    return LlmClient(
        load_settings(data),
        transport=httpx.MockTransport(script),
        rng=lambda: 0.0,
        sleep=lambda _seconds: None,
    )


def _chat(content: str, usage: Mapping[str, Any] | None = None) -> httpx.Response:
    body: dict[str, Any] = {
        "id": "chatcmpl-test",
        "object": "chat.completion",
        "choices": [
            {
                "index": 0,
                "message": {"role": "assistant", "content": content},
                "finish_reason": "stop",
            }
        ],
    }
    if usage is not None:
        body["usage"] = dict(usage)
    return httpx.Response(200, json=body)


def _dump(payload: Mapping[str, Any]) -> str:
    return json.dumps(payload, ensure_ascii=False)


def _request(seed: Seed, **overrides: str) -> IntegrationRequest:
    return IntegrationRequest(
        tenant_id=seed.tenant_id,
        service_id=seed.service_id,
        service_name=overrides.get("service_name", "checkout"),
        commit_sha=overrides.get("commit_sha", COMMIT),
        api_text=overrides.get("api_text", "POST /v1/reservations"),
        calls_text=overrides.get("calls_text", "клиент inventory:8080"),
        env_text=overrides.get("env_text", ""),
        sql_text=overrides.get("sql_text", "select id from checkout"),
        known_services=("inventory", "checkout"),
    )


def _job(seed: Seed, **overrides: object) -> JobCheckpoint:
    job = JobCheckpoint(
        job_id=seed.job_id,
        service_id=seed.service_id,
        status="running",
        attempt=1,
    )
    for key, value in overrides.items():
        setattr(job, key, value)
    return job


def _persist(
    dsn: str,
    seed: Seed,
    script: Script,
    payload: Mapping[str, Any],
    *,
    request: IntegrationRequest | None = None,
    job: JobCheckpoint | None = None,
    env: Mapping[str, str] | None = None,
    with_store: bool = False,
) -> JobCheckpoint:
    if not script.items:
        script.items.append(_chat(_dump(payload), USAGE))
    return run_integrations(
        job or _job(seed),
        _client(script, **dict(env or {})),
        request or _request(seed),
        writer=PassportRepository(dsn, schema=SCHEMA),
        store=JobStepRepository(dsn, schema=SCHEMA) if with_store else None,
        fixture_key="checkout",
    )


def _minimal(slugs: Sequence[str]) -> dict[str, Any]:
    return {
        "sections": [
            {
                "slug": slug,
                "title": "Раздел",
                "body_md": f"Текст раздела {slug}.",
                "source_refs": [{"path": "README.md", "start_line": 1, "end_line": 2}],
            }
            for slug in slugs
        ]
    }


def _db(name: str) -> dict[str, Any]:
    return {
        "kind": "db",
        "sync_mode": "sync",
        "method": "query",
        "endpoint": name,
        "description_ru": f"Хранит {name}.",
        "fingerprint": name,
        "confidence_hint": "low",
    }


def _checkout_db_payload(*names: str) -> dict[str, Any]:
    return {
        "integrations": [_db(name) for name in names],
        "databases": [
            {"engine": "postgresql", "name": name, "description_ru": f"База {name}."}
            for name in names
        ],
        "brokers": [],
        "fingerprints": [{"kind": "db", "value": name} for name in names],
        "key_env": [],
    }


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
            "link_source": ("manual", "auto"),
            "broker_resource_kind": ("queue", "topic"),
            "integration_kind": ("http", "grpc", "broker", "db"),
            "sync_mode": ("sync", "async"),
            "confidence_level": ("high", "medium", "low"),
            "node_kind": ("service", "database", "broker", "stub"),
            "contract_kind": ("openapi", "proto", "asyncapi"),
            "fingerprint_kind": ("http_host", "grpc_service", "topic", "db"),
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
              attempt integer NOT NULL DEFAULT 1,
              token_usage integer NOT NULL DEFAULT 0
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
            CREATE TABLE {SCHEMA}.service_database (
              id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
              service_id uuid NOT NULL REFERENCES {SCHEMA}.service (id) ON DELETE CASCADE,
              engine text NOT NULL,
              name text NOT NULL,
              description text NOT NULL DEFAULT '',
              UNIQUE (service_id, engine, name)
            )
            """,
            f"""
            CREATE TABLE {SCHEMA}.service_broker_resource (
              id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
              service_id uuid NOT NULL REFERENCES {SCHEMA}.service (id) ON DELETE CASCADE,
              kind {SCHEMA}.broker_resource_kind NOT NULL,
              name text NOT NULL,
              description text NOT NULL DEFAULT '',
              UNIQUE (service_id, kind, name)
            )
            """,
            f"""
            CREATE TABLE {SCHEMA}.service_key_env (
              id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
              service_id uuid NOT NULL REFERENCES {SCHEMA}.service (id) ON DELETE CASCADE,
              source {SCHEMA}.link_source NOT NULL,
              name text NOT NULL,
              description text NOT NULL DEFAULT '',
              CONSTRAINT service_key_env_name_chk CHECK (name ~ '^[A-Z][A-Z0-9_]{{0,63}}$'),
              UNIQUE (service_id, name)
            )
            """,
            f"""
            CREATE TABLE {SCHEMA}.fingerprint (
              id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
              service_id uuid NOT NULL REFERENCES {SCHEMA}.service (id) ON DELETE CASCADE,
              kind {SCHEMA}.fingerprint_kind NOT NULL,
              value text NOT NULL,
              UNIQUE (service_id, kind, value)
            )
            """,
            f"""
            CREATE TABLE {SCHEMA}.graph_node (
              id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
              kind {SCHEMA}.node_kind NOT NULL,
              service_id uuid REFERENCES {SCHEMA}.service (id) ON DELETE CASCADE,
              tenant_id uuid REFERENCES {SCHEMA}.tenant (id),
              owner_service_id uuid REFERENCES {SCHEMA}.service (id) ON DELETE CASCADE,
              label text NOT NULL,
              stub_key text,
              ambiguous boolean NOT NULL DEFAULT false,
              stale boolean NOT NULL DEFAULT false,
              created_at timestamptz NOT NULL DEFAULT now(),
              CONSTRAINT graph_node_service_kind_chk CHECK (
                (kind = 'service' AND service_id IS NOT NULL)
                OR (kind = 'stub' AND service_id IS NULL AND stub_key IS NOT NULL)
                OR (kind IN ('database', 'broker') AND owner_service_id IS NOT NULL)
              ),
              CONSTRAINT graph_node_tenant_chk CHECK (
                (kind = 'stub' AND tenant_id IS NULL)
                OR (kind <> 'stub' AND tenant_id IS NOT NULL)
              )
            )
            """,
            f"""
            CREATE UNIQUE INDEX graph_node_service_uidx
              ON {SCHEMA}.graph_node (service_id)
              WHERE kind = 'service'
            """,
            f"""
            CREATE TABLE {SCHEMA}.integration (
              id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
              source_service_id uuid NOT NULL REFERENCES {SCHEMA}.service (id) ON DELETE CASCADE,
              target_service_id uuid REFERENCES {SCHEMA}.service (id) ON DELETE SET NULL,
              target_node_id uuid REFERENCES {SCHEMA}.graph_node (id) ON DELETE SET NULL,
              kind {SCHEMA}.integration_kind NOT NULL,
              sync_mode {SCHEMA}.sync_mode NOT NULL,
              method text NOT NULL DEFAULT '',
              endpoint text NOT NULL DEFAULT '',
              description_ru text NOT NULL DEFAULT '',
              contract_kind {SCHEMA}.contract_kind,
              contract_ref text,
              code_path text,
              code_start integer,
              code_end integer,
              confidence {SCHEMA}.confidence_level NOT NULL,
              confidence_reason text NOT NULL DEFAULT '',
              fingerprint text NOT NULL DEFAULT '',
              target_alias text NOT NULL DEFAULT '',
              broker_protocol text,
              direction text NOT NULL DEFAULT 'out',
              api_style text,
              peer_confirmed boolean NOT NULL DEFAULT false,
              commit_sha text,
              active boolean NOT NULL DEFAULT true,
              CONSTRAINT integration_lines_chk CHECK (
                (code_start IS NULL AND code_end IS NULL)
                OR (code_start >= 1 AND code_end >= code_start)
              ),
              CONSTRAINT integration_contract_chk CHECK (
                (contract_kind IS NULL AND contract_ref IS NULL)
                OR (
                  contract_kind IS NOT NULL
                  AND contract_ref IS NOT NULL
                  AND contract_ref <> ''
                )
              ),
              CONSTRAINT integration_broker_protocol_chk CHECK (
                (kind = 'broker' AND broker_protocol IN ('kafka', 'rabbitmq', 'other'))
                OR (kind <> 'broker' AND broker_protocol IS NULL)
              ),
              CONSTRAINT integration_direction_chk CHECK (
                (kind = 'broker' AND direction IN ('out', 'in'))
                OR (kind <> 'broker' AND direction = 'out')
              ),
              CONSTRAINT integration_api_style_chk CHECK (
                (kind = 'http' AND (api_style IS NULL OR api_style IN ('graphql', 'websocket')))
                OR (kind <> 'http' AND api_style IS NULL)
              )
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
              source {SCHEMA}.doc_change_source NOT NULL
            )
            """,
        ]
        for statement in statements:
            await connection.execute(statement)
    finally:
        await connection.close()


async def _seed(dsn: str, service_name: str) -> Seed:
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
            f"INSERT INTO {SCHEMA}.service (id, tenant_id, name) VALUES ($1::uuid, $2::uuid, $3)",
            created.service_id,
            created.tenant_id,
            service_name,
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
            f"DELETE FROM {SCHEMA}.tenant WHERE id = $1::uuid",
            created.tenant_id,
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


def _integrations(dsn: str, service_id: str) -> list[dict[str, Any]]:
    return asyncio.run(
        _fetch(
            dsn,
            f"""
            SELECT kind::text AS kind, sync_mode::text AS sync_mode, method, endpoint,
                   description_ru, fingerprint, target_alias, confidence::text AS confidence,
                   direction, broker_protocol, api_style, contract_kind::text AS contract_kind,
                   contract_ref, code_path, code_start, code_end, active,
                   target_service_id::text AS target_service_id,
                   target_node_id::text AS target_node_id, commit_sha
            FROM {SCHEMA}.integration
            WHERE source_service_id = $1::uuid
            ORDER BY kind, fingerprint
            """,
            service_id,
        )
    )


def _fingerprints(dsn: str, service_id: str) -> set[tuple[str, str]]:
    rows = asyncio.run(
        _fetch(
            dsn,
            f"""
            SELECT kind::text AS kind, value
            FROM {SCHEMA}.fingerprint
            WHERE service_id = $1::uuid
            """,
            service_id,
        )
    )
    return {(str(row["kind"]), str(row["value"])) for row in rows}


def _nodes(dsn: str, service_id: str) -> list[dict[str, Any]]:
    return asyncio.run(
        _fetch(
            dsn,
            f"""
            SELECT id::text AS id, kind::text AS kind, label,
                   service_id::text AS service_id,
                   owner_service_id::text AS owner_service_id,
                   tenant_id::text AS tenant_id
            FROM {SCHEMA}.graph_node
            WHERE service_id = $1::uuid OR owner_service_id = $1::uuid
            ORDER BY kind, label
            """,
            service_id,
        )
    )


def _texts(dsn: str, service_id: str) -> str:
    rows = asyncio.run(
        _fetch(
            dsn,
            f"""
            SELECT description_ru AS text FROM {SCHEMA}.integration
              WHERE source_service_id = $1::uuid
            UNION ALL
            SELECT endpoint FROM {SCHEMA}.integration WHERE source_service_id = $1::uuid
            UNION ALL
            SELECT fingerprint FROM {SCHEMA}.integration WHERE source_service_id = $1::uuid
            UNION ALL
            SELECT description FROM {SCHEMA}.service_database WHERE service_id = $1::uuid
            UNION ALL
            SELECT description FROM {SCHEMA}.service_broker_resource WHERE service_id = $1::uuid
            UNION ALL
            SELECT description FROM {SCHEMA}.service_key_env WHERE service_id = $1::uuid
            UNION ALL
            SELECT name FROM {SCHEMA}.service_key_env WHERE service_id = $1::uuid
            UNION ALL
            SELECT value FROM {SCHEMA}.fingerprint WHERE service_id = $1::uuid
            UNION ALL
            SELECT label FROM {SCHEMA}.graph_node
              WHERE service_id = $1::uuid OR owner_service_id = $1::uuid
            """,
            service_id,
        )
    )
    return "\n".join(str(row["text"]) for row in rows)


def test_ac_analyzer_040_db_writes_http_and_fingerprint(passport_dsn: str, seed: Seed) -> None:
    script = Script([_chat(_dump(EXAMPLE), USAGE)])
    job = _persist(passport_dsn, seed, script, EXAMPLE, with_store=True)
    assert job.steps["integrations"].status == "succeeded"
    rows = _integrations(passport_dsn, seed.service_id)
    assert len(rows) == 1
    row = rows[0]
    assert row["kind"] == "http"
    assert row["fingerprint"] == "inventory:8080"
    assert row["target_alias"] == "inventory"
    assert row["direction"] == "out"
    assert row["method"] == "POST"
    assert row["confidence"] == "high"
    assert row["contract_kind"] == "openapi"
    assert row["contract_ref"] == "createReservation"
    assert row["code_start"] == 15
    assert row["code_end"] == 40
    assert row["broker_protocol"] is None
    assert row["target_service_id"] is None
    assert row["active"] is True
    fingerprints = _fingerprints(passport_dsn, seed.service_id)
    assert ("http_host", "inventory:8080") in fingerprints
    assert ("http_host", "checkout:8080") in fingerprints
    assert ("db", "checkout") in fingerprints
    databases = asyncio.run(
        _fetch(
            passport_dsn,
            f"""
            SELECT engine, name, description
            FROM {SCHEMA}.service_database
            WHERE service_id = $1::uuid
            """,
            seed.service_id,
        )
    )
    assert databases == [
        {"engine": "postgresql", "name": "checkout", "description": "Заказы и позиции."}
    ]
    keys = asyncio.run(
        _fetch(
            passport_dsn,
            f"""
            SELECT source::text AS source, name, description
            FROM {SCHEMA}.service_key_env WHERE service_id = $1::uuid
            """,
            seed.service_id,
        )
    )
    assert keys == [{"source": "auto", "name": "DATABASE_URL", "description": FIXED_SECRET}]
    nodes = _nodes(passport_dsn, seed.service_id)
    service_nodes = [node for node in nodes if node["kind"] == "service"]
    assert len(service_nodes) == 1
    assert service_nodes[0]["service_id"] == seed.service_id
    assert service_nodes[0]["tenant_id"] == seed.tenant_id
    assert service_nodes[0]["label"] == "checkout"
    step = asyncio.run(
        _fetch(
            passport_dsn,
            f"""
            SELECT status::text AS status, input_hash, error_code
            FROM {SCHEMA}.job_step
            WHERE job_id = $1::uuid AND step_code = 'integrations'
            """,
            seed.job_id,
        )
    )
    assert step[0]["status"] == "succeeded"
    assert step[0]["error_code"] is None
    assert isinstance(step[0]["input_hash"], str) and len(step[0]["input_hash"]) == 64


def test_ac_analyzer_046_db_inventory_broker_protocol(passport_dsn: str, seed: Seed) -> None:
    script = Script([_chat(_dump(INVENTORY), USAGE)])
    job = _persist(
        passport_dsn,
        seed,
        script,
        INVENTORY,
        request=_request(seed, service_name="inventory"),
    )
    assert job.error_code is None
    rows = _integrations(passport_dsn, seed.service_id)
    broker = next(row for row in rows if row["kind"] == "broker")
    assert broker["broker_protocol"] == "rabbitmq"
    assert broker["direction"] == "out"
    assert broker["fingerprint"] == "stock.reserved"
    assert broker["method"] == "publish"
    database = next(row for row in rows if row["kind"] == "db")
    assert database["target_service_id"] is None
    assert database["direction"] == "out"
    nodes = _nodes(passport_dsn, seed.service_id)
    db_node = next(node for node in nodes if node["kind"] == "database")
    assert db_node["label"] == "inventory db"
    assert db_node["owner_service_id"] == seed.service_id
    assert database["target_node_id"] == db_node["id"]
    brokers = asyncio.run(
        _fetch(
            passport_dsn,
            f"""
            SELECT kind::text AS kind, name
            FROM {SCHEMA}.service_broker_resource WHERE service_id = $1::uuid
            """,
            seed.service_id,
        )
    )
    assert brokers == [{"kind": "topic", "name": "stock.reserved"}]
    fingerprints = _fingerprints(passport_dsn, seed.service_id)
    assert ("topic", "stock.reserved") in fingerprints
    assert ("db", "inventory") in fingerprints
    assert ("http_host", "inventory:8080") in fingerprints


def test_ac_core_062_db_checkout_database_node(passport_dsn: str, seed: Seed) -> None:
    payload = _checkout_db_payload("checkout")
    script = Script([_chat(_dump(payload), USAGE)])
    job = _persist(passport_dsn, seed, script, payload)
    assert job.error_code is None
    nodes = _nodes(passport_dsn, seed.service_id)
    service_nodes = [node for node in nodes if node["kind"] == "service"]
    db_nodes = [node for node in nodes if node["kind"] == "database"]
    assert len(service_nodes) == 1
    assert service_nodes[0]["service_id"] == seed.service_id
    assert service_nodes[0]["tenant_id"] == seed.tenant_id
    assert len(db_nodes) == 1
    assert db_nodes[0]["label"] == "checkout db"
    assert db_nodes[0]["owner_service_id"] == seed.service_id
    assert db_nodes[0]["tenant_id"] == seed.tenant_id
    assert db_nodes[0]["service_id"] is None
    rows = _integrations(passport_dsn, seed.service_id)
    assert len(rows) == 1
    assert rows[0]["kind"] == "db"
    assert rows[0]["target_service_id"] is None
    assert rows[0]["target_node_id"] == db_nodes[0]["id"]
    assert rows[0]["fingerprint"] == "checkout"


def test_ac_analyzer_028_db_structural_persists_and_calls_minimal_edit(
    passport_dsn: str, seed: Seed
) -> None:
    script = Script(
        [
            _chat(_dump(EXAMPLE), USAGE),
            _chat(_dump(_minimal(["overview"])), USAGE),
        ]
    )
    job = run_update(
        _job(seed),
        _client(script),
        {
            "class": "structural",
            "reason_ru": "Появился клиент.",
            "affected_sections": ["overview"],
        },
        sections={"overview": "Обзор сервиса checkout.", "other": "чужой раздел"},
        request=_request(seed),
        writer=PassportRepository(passport_dsn, schema=SCHEMA),
        store=JobStepRepository(passport_dsn, schema=SCHEMA),
    )
    assert job.error_code is None
    names = [
        json.loads(request.content.decode("utf-8"))["response_format"]["json_schema"]["name"]
        for request in script.requests
    ]
    assert names == ["integrations", "minimal_edit"]
    assert "чужой раздел" not in script.requests[1].content.decode("utf-8")
    rows = _integrations(passport_dsn, seed.service_id)
    assert len(rows) == 1
    assert rows[0]["kind"] == "http"
    assert rows[0]["fingerprint"] == "inventory:8080"


def test_ac_analyzer_041_db_keeps_broken_mermaid(passport_dsn: str, seed: Seed) -> None:
    repo = PassportRepository(passport_dsn, schema=SCHEMA)
    job = save_documentation_section(
        _job(seed),
        repo,
        service_id=seed.service_id,
        slug="overview",
        title="Обзор",
        body_md=BROKEN_MERMAID,
        commit_sha=COMMIT,
    )
    replaced = BROKEN_MERMAID + "\nЕще одна строка без проверки mermaid.\n"
    job = save_documentation_section(
        job,
        repo,
        service_id=seed.service_id,
        slug="overview",
        title="Обзор",
        body_md=replaced,
        commit_sha=OTHER_COMMIT,
    )
    assert job.status == "running"
    assert job.error_code is None
    sections = asyncio.run(
        _fetch(
            passport_dsn,
            f"""
            SELECT slug, body_md, body_hash, commit_sha
            FROM {SCHEMA}.doc_section WHERE service_id = $1::uuid
            """,
            seed.service_id,
        )
    )
    assert len(sections) == 1
    assert sections[0]["body_md"] == replaced
    assert "A -->" in sections[0]["body_md"]
    assert "```mermaid" in sections[0]["body_md"]
    assert len(sections[0]["body_hash"]) == 64
    versions = asyncio.run(
        _fetch(
            passport_dsn,
            f"""
            SELECT body_md, source::text AS source
            FROM {SCHEMA}.doc_section_version WHERE service_id = $1::uuid
            ORDER BY body_md
            """,
            seed.service_id,
        )
    )
    assert len(versions) == 2
    assert {row["source"] for row in versions} == {"init"}
    assert any("A -->" in row["body_md"] for row in versions)


def test_db_strips_secret_values(passport_dsn: str, seed: Seed) -> None:
    payload = json.loads(json.dumps(EXAMPLE))
    payload["key_env"] = [
        {"name": "DATABASE_URL", "description_ru": f"строка {SECRET_URL}"},
        {"name": "API_KEY", "description_ru": "ключ sk-live"},
    ]
    payload["integrations"][0]["description_ru"] = f"вызов {SECRET_TOKEN}"
    payload["databases"][0]["description_ru"] = f"база {SECRET_URL}"
    script = Script([_chat(_dump(payload), USAGE)])
    request = _request(
        seed,
        env_text=(
            f"DATABASE_URL={SECRET_URL}\nAPI_KEY=sk-live\nAuthorization: Bearer {SECRET_TOKEN}\n"
        ),
        sql_text=SECRET_URL,
    )
    job = _persist(passport_dsn, seed, script, payload, request=request)
    assert job.error_code is None
    prompt = script.requests[0].content.decode("utf-8")
    assert "secret" not in prompt
    assert SECRET_TOKEN not in prompt
    blob = _texts(passport_dsn, seed.service_id)
    assert "secret" not in blob
    assert SECRET_TOKEN not in blob
    assert "sk-live" not in blob
    keys = asyncio.run(
        _fetch(
            passport_dsn,
            f"SELECT name, description FROM {SCHEMA}.service_key_env WHERE service_id = $1::uuid",
            seed.service_id,
        )
    )
    by_name = {str(row["name"]): str(row["description"]) for row in keys}
    assert by_name["DATABASE_URL"] == FIXED_SECRET
    assert by_name["API_KEY"] == FIXED_SECRET


def test_db_checkpoint_dedup_keeps_one_row(passport_dsn: str, seed: Seed) -> None:
    first_script = Script([_chat(_dump(EXAMPLE), USAGE)])
    first = _persist(passport_dsn, seed, first_script, EXAMPLE, with_store=True)
    digest = first.steps["integrations"].input_hash
    second_script = Script([])
    second = _persist(passport_dsn, seed, second_script, EXAMPLE, with_store=True)
    assert second_script.requests == []
    assert second.steps["integrations"].input_hash == digest
    assert len(_integrations(passport_dsn, seed.service_id)) == 1
    third_script = Script([_chat(_dump(INVENTORY), USAGE)])
    third = _persist(
        passport_dsn,
        seed,
        third_script,
        INVENTORY,
        request=_request(seed, commit_sha=OTHER_COMMIT, service_name="inventory"),
        with_store=True,
    )
    assert len(third_script.requests) == 1
    assert third.steps["integrations"].input_hash != digest
    kinds = {row["kind"] for row in _integrations(passport_dsn, seed.service_id) if row["active"]}
    assert "broker" in kinds


def test_db_manual_key_env_is_not_overwritten(passport_dsn: str, seed: Seed) -> None:
    asyncio.run(
        _fetch(
            passport_dsn,
            f"""
            INSERT INTO {SCHEMA}.service_key_env (service_id, source, name, description)
            VALUES ($1::uuid, 'manual', 'LOG_LEVEL', 'ручное описание')
            RETURNING name
            """,
            seed.service_id,
        )
    )
    payload = json.loads(json.dumps(EXAMPLE))
    payload["key_env"] = [
        {"name": "LOG_LEVEL", "description_ru": "Новый уровень."},
        {"name": "API_KEY", "description_ru": "ключ sk-live"},
    ]
    script = Script([_chat(_dump(payload), USAGE)])
    _persist(passport_dsn, seed, script, payload)
    keys = asyncio.run(
        _fetch(
            passport_dsn,
            f"""
            SELECT source::text AS source, name, description
            FROM {SCHEMA}.service_key_env WHERE service_id = $1::uuid
            ORDER BY name
            """,
            seed.service_id,
        )
    )
    by_name = {str(row["name"]): row for row in keys}
    assert by_name["LOG_LEVEL"]["source"] == "manual"
    assert by_name["LOG_LEVEL"]["description"] == "ручное описание"
    assert by_name["API_KEY"]["source"] == "auto"
    assert by_name["API_KEY"]["description"] == FIXED_SECRET


def test_db_repeat_drops_database_node_missing_from_answer(passport_dsn: str, seed: Seed) -> None:
    first = _checkout_db_payload("old", "checkout")
    second = _checkout_db_payload("checkout")
    first_script = Script([_chat(_dump(first), USAGE)])
    _persist(passport_dsn, seed, first_script, first, request=_request(seed, commit_sha=COMMIT))
    second_script = Script([_chat(_dump(second), USAGE)])
    _persist(
        passport_dsn,
        seed,
        second_script,
        second,
        request=_request(seed, commit_sha=OTHER_COMMIT),
    )
    nodes = _nodes(passport_dsn, seed.service_id)
    labels = {node["label"] for node in nodes if node["kind"] == "database"}
    assert labels == {"checkout db"}
    assert len([node for node in nodes if node["kind"] == "service"]) == 1
    rows = {row["fingerprint"]: row for row in _integrations(passport_dsn, seed.service_id)}
    checkout_node = next(node for node in nodes if node["label"] == "checkout db")
    assert rows["old"]["active"] is False
    assert rows["old"]["target_node_id"] is None
    assert rows["checkout"]["active"] is True
    assert rows["checkout"]["target_node_id"] == checkout_node["id"]
    assert rows["checkout"]["target_service_id"] is None


def test_db_llm_auth_schema_transport_and_ceilings_do_not_persist(
    passport_dsn: str, seed: Seed
) -> None:
    auth = Script([httpx.Response(401, json={"error": {"message": "no"}})])
    auth_job = _persist(passport_dsn, seed, auth, EXAMPLE, with_store=True)
    assert auth_job.error_code == "LLM_AUTH"
    assert auth_job.status == "failed"
    assert _integrations(passport_dsn, seed.service_id) == []

    broken = json.loads(json.dumps(INVENTORY))
    del broken["integrations"][0]["role"]
    del broken["integrations"][0]["broker_protocol"]
    schema_script = Script([_chat(_dump(broken))] * 8)
    schema_job = _persist(passport_dsn, seed, schema_script, broken, with_store=True)
    assert schema_job.error_code == "LLM_SCHEMA"
    assert _integrations(passport_dsn, seed.service_id) == []

    transport = Script([httpx.Response(500, json={"error": {"message": "down"}})] * 8)
    transport_job = _persist(passport_dsn, seed, transport, EXAMPLE, with_store=True)
    assert transport_job.error_code == "LLM_TRANSPORT"
    assert transport_job.status == "queued"
    assert transport_job.attempt == 2
    assert _integrations(passport_dsn, seed.service_id) == []

    usage = {"prompt_tokens": 1, "completion_tokens": 1, "total_tokens": 6}
    ceiling = Script([_chat(_dump(EXAMPLE), usage)])
    ceiling_job = _persist(
        passport_dsn,
        seed,
        ceiling,
        EXAMPLE,
        env={"DAAS_STEP_TOKEN_CEILING_INTEGRATIONS": "5"},
        with_store=True,
    )
    assert ceiling_job.error_code == "STEP_TOKEN_CEILING"
    assert _integrations(passport_dsn, seed.service_id) == []

    blocked = Script([])
    budget_job = _persist(
        passport_dsn,
        seed,
        blocked,
        EXAMPLE,
        job=_job(seed, token_usage=1000000),
        with_store=True,
    )
    assert budget_job.error_code == "TOKEN_BUDGET_EXCEEDED"
    assert blocked.requests == []
    assert _integrations(passport_dsn, seed.service_id) == []


def test_passport_repository_hides_dsn() -> None:
    repo = PassportRepository("postgresql://daas:change-me@127.0.0.1:1/daas")
    with pytest.raises(DatabaseUnreachable) as error:
        repo.apply(
            IntegrationSnapshot(
                tenant_id="00000000-0000-4000-8000-0000000000aa",
                service_id="00000000-0000-4000-8000-0000000000bb",
                service_label="checkout",
                commit_sha=COMMIT,
                integrations=(),
                databases=(),
                brokers=(),
                fingerprints=(),
                key_env=(),
            )
        )
    assert str(error.value) == "Не удалось подключиться к базе"
    assert "change-me" not in str(error.value)


def test_passport_repository_rejects_unsafe_schema() -> None:
    with pytest.raises(ValueError, match="Имя схемы чекпоинтов недопустимо"):
        PassportRepository(database_url(), schema="t_an_010;drop")
