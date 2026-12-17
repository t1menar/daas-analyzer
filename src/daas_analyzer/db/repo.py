"""Проверка схемы и доступ к PostgreSQL."""

from __future__ import annotations

import asyncio
import json
import re
from collections.abc import Mapping, Sequence
from datetime import datetime
from typing import Any

import asyncpg

from daas_analyzer.domain.errors import (
    AnalyzerError,
    FailureOutcome,
    MigrationsMissing,
    settle_failure,
)
from daas_analyzer.domain.models import (
    ApiContractRecord,
    ApiOperationRecord,
    ChunkDraft,
    DocumentationSnapshot,
    IndexMessage,
    IntegrationSnapshot,
    JobClaim,
    OutboxInsert,
    SectionRecord,
    ServiceContext,
    ServiceGitTarget,
    StackComponent,
    StepCheckpoint,
    StoredChunk,
    StoredIntegration,
)
from daas_analyzer.domain.outcome import (
    ACTIVE,
    STEP_CODES,
    plan_claim,
    plan_failure,
    started_record,
    waiting_record,
)

_SCHEMA_NAME = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_LOAD_STEPS = """
SELECT step_code::text AS step_code,
       status::text AS status,
       input_hash,
       output,
       error_code,
       error_message,
       token_usage,
       started_at,
       finished_at
FROM job_step
WHERE job_id = $1::uuid
"""
_UPSERT_STEP = """
INSERT INTO job_step (
    job_id, service_id, step_code, status, input_hash, output,
    error_code, error_message, token_usage, started_at, finished_at
)
VALUES (
    $1::uuid, $2::uuid, $3::step_code, $4::step_status, $5, $6::jsonb,
    $7, $8, $9, $10, $11
)
ON CONFLICT (job_id, step_code) DO UPDATE SET
    service_id = EXCLUDED.service_id,
    status = EXCLUDED.status,
    input_hash = EXCLUDED.input_hash,
    output = EXCLUDED.output,
    error_code = EXCLUDED.error_code,
    error_message = EXCLUDED.error_message,
    token_usage = EXCLUDED.token_usage,
    started_at = EXCLUDED.started_at,
    finished_at = EXCLUDED.finished_at
"""

_SCHEMA_MIGRATIONS_EXISTS = """
SELECT EXISTS (
    SELECT 1
    FROM pg_catalog.pg_class AS c
    INNER JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace
    WHERE c.relname = 'schema_migrations'
      AND c.relkind = 'r'
      AND n.nspname <> 'information_schema'
      AND n.nspname NOT LIKE 'pg_%'
)
"""


class DatabaseUnreachable(Exception):
    """База не ответила. Текст фиксированный, без DSN и пароля."""

    def __init__(self) -> None:
        super().__init__("Не удалось подключиться к базе")


async def _schema_migrations_exists(dsn: str) -> bool:
    connection = await asyncpg.connect(dsn, timeout=3)
    try:
        found = await connection.fetchval(_SCHEMA_MIGRATIONS_EXISTS)
    finally:
        await connection.close()
    return bool(found)


def _object_output(value: object) -> dict[str, Any]:
    if value is None:
        return {}
    parsed: object = value
    if isinstance(value, str):
        try:
            parsed = json.loads(value)
        except json.JSONDecodeError:
            raise AnalyzerError("UNHANDLED", "Чекпоинт шага содержит не объект") from None
    if not isinstance(parsed, dict):
        raise AnalyzerError("UNHANDLED", "Чекпоинт шага содержит не объект")
    return parsed


class JobStepRepository:
    """Чтение и запись строк job_step. Правил шага здесь нет."""

    def __init__(self, dsn: str, *, schema: str = "public") -> None:
        if _SCHEMA_NAME.fullmatch(schema) is None:
            raise ValueError("Имя схемы чекпоинтов недопустимо")
        self._dsn = dsn
        self._schema = schema

    def load(self, job_id: str) -> dict[str, StepCheckpoint]:
        return asyncio.run(self._load(job_id))

    def save(self, job_id: str, service_id: str, step: StepCheckpoint) -> None:
        asyncio.run(self._save(job_id, service_id, step))

    async def _connect(self) -> Any:
        try:
            connection = await asyncpg.connect(self._dsn, timeout=3)
        except Exception:
            raise DatabaseUnreachable() from None
        try:
            await connection.execute(f'SET search_path TO "{self._schema}"')
        except Exception:
            await connection.close()
            raise AnalyzerError("UNHANDLED", "Не удалось прочитать чекпоинт шага") from None
        return connection

    async def _load(self, job_id: str) -> dict[str, StepCheckpoint]:
        connection = await self._connect()
        try:
            try:
                rows = await connection.fetch(_LOAD_STEPS, job_id)
            except Exception:
                raise AnalyzerError("UNHANDLED", "Не удалось прочитать чекпоинт шага") from None
        finally:
            await connection.close()
        loaded: dict[str, StepCheckpoint] = {}
        for row in rows:
            loaded[str(row["step_code"])] = StepCheckpoint(
                step_code=str(row["step_code"]),
                status=str(row["status"]),
                output=_object_output(row["output"]),
                token_usage=int(row["token_usage"]),
                calls=(),
                input_hash=None if row["input_hash"] is None else str(row["input_hash"]),
                error_code=None if row["error_code"] is None else str(row["error_code"]),
                error_message=None if row["error_message"] is None else str(row["error_message"]),
                started_at=row["started_at"],
                finished_at=row["finished_at"],
            )
        return loaded

    async def _save(self, job_id: str, service_id: str, step: StepCheckpoint) -> None:
        connection = await self._connect()
        try:
            try:
                await connection.execute(
                    _UPSERT_STEP,
                    job_id,
                    service_id,
                    step.step_code,
                    step.status,
                    step.input_hash,
                    json.dumps(step.output, ensure_ascii=False),
                    step.error_code,
                    step.error_message,
                    step.token_usage,
                    step.started_at,
                    step.finished_at,
                )
            except Exception:
                raise AnalyzerError("UNHANDLED", "Не удалось записать чекпоинт шага") from None
        finally:
            await connection.close()


class ProjectMapRepository:
    """Описание сервиса и полная замена стека. Непустое описание не затирается."""

    def __init__(self, dsn: str, *, schema: str = "public") -> None:
        if _SCHEMA_NAME.fullmatch(schema) is None:
            raise ValueError("Имя схемы карты проекта недопустимо")
        self._dsn = dsn
        self._schema = schema

    def description(self, service_id: str) -> str:
        return asyncio.run(self._description(service_id))

    def apply(
        self,
        service_id: str,
        *,
        description: str | None,
        stack: Sequence[StackComponent],
    ) -> None:
        asyncio.run(self._apply(service_id, description, tuple(stack)))

    async def _connect(self) -> Any:
        try:
            connection = await asyncpg.connect(self._dsn, timeout=3)
        except Exception:
            raise DatabaseUnreachable() from None
        try:
            await connection.execute(f'SET search_path TO "{self._schema}"')
        except Exception:
            await connection.close()
            raise AnalyzerError("UNHANDLED", "Не удалось прочитать описание сервиса") from None
        return connection

    async def _description(self, service_id: str) -> str:
        connection = await self._connect()
        try:
            try:
                row = await connection.fetchrow(
                    "SELECT description FROM service WHERE id = $1::uuid",
                    service_id,
                )
            except Exception:
                raise AnalyzerError("UNHANDLED", "Не удалось прочитать описание сервиса") from None
        finally:
            await connection.close()
        if row is None:
            raise AnalyzerError("UNHANDLED", "Сервис не найден")
        value = row["description"]
        if not isinstance(value, str):
            raise AnalyzerError("UNHANDLED", "Не удалось прочитать описание сервиса")
        return value

    async def _apply(
        self,
        service_id: str,
        description: str | None,
        stack: tuple[StackComponent, ...],
    ) -> None:
        connection = await self._connect()
        try:
            try:
                async with connection.transaction():
                    row = await connection.fetchrow(
                        "SELECT description FROM service WHERE id = $1::uuid FOR UPDATE",
                        service_id,
                    )
                    if row is None:
                        raise AnalyzerError("UNHANDLED", "Сервис не найден")
                    current = row["description"]
                    if not isinstance(current, str):
                        raise AnalyzerError("UNHANDLED", "Не удалось прочитать описание сервиса")
                    if description is not None and current.strip() == "":
                        await connection.execute(
                            "UPDATE service SET description = $2 WHERE id = $1::uuid",
                            service_id,
                            description,
                        )
                    await connection.execute(
                        "DELETE FROM service_stack WHERE service_id = $1::uuid",
                        service_id,
                    )
                    if stack:
                        await connection.executemany(
                            """
                            INSERT INTO service_stack (service_id, name, version)
                            VALUES ($1::uuid, $2, $3)
                            """,
                            [(service_id, item.name, item.version) for item in stack],
                        )
            except AnalyzerError:
                raise
            except Exception:
                raise AnalyzerError("UNHANDLED", "Не удалось записать карту проекта") from None
        finally:
            await connection.close()


class ApiRepository:
    """Полная замена контрактов и операций сервиса одной транзакцией."""

    def __init__(self, dsn: str, *, schema: str = "public") -> None:
        if _SCHEMA_NAME.fullmatch(schema) is None:
            raise ValueError("Имя схемы операций недопустимо")
        self._dsn = dsn
        self._schema = schema

    def replace(
        self,
        service_id: str,
        *,
        commit_sha: str,
        contracts: Sequence[ApiContractRecord],
        operations: Sequence[ApiOperationRecord],
    ) -> None:
        asyncio.run(
            self._replace(
                service_id,
                commit_sha,
                tuple(contracts),
                tuple(operations),
            )
        )

    async def _connect(self) -> Any:
        try:
            connection = await asyncpg.connect(self._dsn, timeout=3)
        except Exception:
            raise DatabaseUnreachable() from None
        try:
            await connection.execute(f'SET search_path TO "{self._schema}"')
        except Exception:
            await connection.close()
            raise AnalyzerError("UNHANDLED", "Не удалось записать операции API") from None
        return connection

    async def _replace(
        self,
        service_id: str,
        commit_sha: str,
        contracts: tuple[ApiContractRecord, ...],
        operations: tuple[ApiOperationRecord, ...],
    ) -> None:
        connection = await self._connect()
        try:
            try:
                async with connection.transaction():
                    await connection.execute(
                        "DELETE FROM api_operation WHERE service_id = $1::uuid",
                        service_id,
                    )
                    await connection.execute(
                        "DELETE FROM api_contract WHERE service_id = $1::uuid",
                        service_id,
                    )
                    ids: dict[tuple[str, str], object] = {}
                    for contract in contracts:
                        row = await connection.fetchrow(
                            """
                            INSERT INTO api_contract (service_id, kind, name, spec, commit_sha)
                            VALUES ($1::uuid, $2::contract_kind, $3, $4::jsonb, $5)
                            RETURNING id
                            """,
                            service_id,
                            contract.kind,
                            contract.name,
                            json.dumps(contract.spec, ensure_ascii=False),
                            commit_sha,
                        )
                        if row is None:
                            raise AnalyzerError("UNHANDLED", "Не удалось записать операции API")
                        ids[(contract.kind, contract.name)] = row["id"]
                    if operations:
                        await connection.executemany(
                            """
                            INSERT INTO api_operation (
                                service_id, contract_id, kind, method, path_or_name, summary,
                                code_path, code_start, code_end
                            )
                            VALUES (
                                $1::uuid, $2::uuid, $3::contract_kind, $4, $5, $6, $7, $8, $9
                            )
                            """,
                            [
                                (
                                    service_id,
                                    ids.get((item.contract_kind or "", item.contract_name or "")),
                                    item.kind,
                                    item.method,
                                    item.path_or_name,
                                    item.summary,
                                    item.code_path,
                                    item.code_start,
                                    item.code_end,
                                )
                                for item in operations
                            ],
                        )
            except AnalyzerError:
                raise
            except Exception:
                raise AnalyzerError("UNHANDLED", "Не удалось записать операции API") from None
        finally:
            await connection.close()


def _identity(stored: StoredIntegration) -> tuple[str, str, str, str, str, str, str]:
    return (
        stored.kind,
        stored.sync_mode,
        stored.method,
        stored.endpoint,
        stored.fingerprint,
        stored.direction,
        stored.broker_protocol or "",
    )


class PassportRepository:
    """Паспорт интеграций и раздел документации. Правил модели здесь нет."""

    def __init__(self, dsn: str, *, schema: str = "public") -> None:
        if _SCHEMA_NAME.fullmatch(schema) is None:
            raise ValueError("Имя схемы чекпоинтов недопустимо")
        self._dsn = dsn
        self._schema = schema

    def apply(self, snapshot: IntegrationSnapshot) -> None:
        asyncio.run(self._apply(snapshot))

    def save_section(self, section: SectionRecord) -> None:
        asyncio.run(self._save_section(section))

    async def _connect(self) -> Any:
        try:
            connection = await asyncpg.connect(self._dsn, timeout=3)
        except Exception:
            raise DatabaseUnreachable() from None
        try:
            await connection.execute(f'SET search_path TO "{self._schema}"')
        except Exception:
            await connection.close()
            raise AnalyzerError("UNHANDLED", "Не удалось записать интеграции") from None
        return connection

    async def _apply(self, snapshot: IntegrationSnapshot) -> None:
        connection = await self._connect()
        try:
            try:
                async with connection.transaction():
                    await _write_snapshot(connection, snapshot)
            except AnalyzerError:
                raise
            except Exception:
                raise AnalyzerError("UNHANDLED", "Не удалось записать интеграции") from None
        finally:
            await connection.close()

    async def _save_section(self, section: SectionRecord) -> None:
        connection = await self._connect()
        try:
            try:
                async with connection.transaction():
                    await _write_section(connection, section)
            except AnalyzerError:
                raise
            except Exception:
                raise AnalyzerError("UNHANDLED", "Не удалось записать раздел") from None
        finally:
            await connection.close()


class DocumentationRepository:
    """Разделы, версии и source_ref. Правила кириллицы остаются в шаге."""

    def __init__(self, dsn: str, *, schema: str = "public") -> None:
        if _SCHEMA_NAME.fullmatch(schema) is None:
            raise ValueError("Имя схемы чекпоинтов недопустимо")
        self._dsn = dsn
        self._schema = schema

    def apply(self, snapshot: DocumentationSnapshot) -> None:
        asyncio.run(self._apply(snapshot))

    def advance_documented_sha(self, service_id: str, head_sha: str) -> None:
        """Пишет last_documented_sha. Разделы и outbox не трогает."""

        if _SHA.fullmatch(head_sha) is None:
            raise AnalyzerError("UNHANDLED", "Sha документации не принят")
        asyncio.run(self._advance_documented_sha(service_id, head_sha))

    async def _connect(self, failure: str = "Не удалось записать документацию") -> Any:
        try:
            connection = await asyncpg.connect(self._dsn, timeout=3)
        except Exception:
            raise DatabaseUnreachable() from None
        try:
            await connection.execute(f'SET search_path TO "{self._schema}"')
        except Exception:
            await connection.close()
            raise AnalyzerError("UNHANDLED", failure) from None
        return connection

    async def _advance_documented_sha(self, service_id: str, head_sha: str) -> None:
        connection = await self._connect("Не удалось записать sha документации")
        try:
            try:
                async with connection.transaction():
                    locked = await connection.fetchval(
                        "SELECT id FROM service WHERE id = $1::uuid FOR UPDATE",
                        service_id,
                    )
                    if locked is None:
                        raise AnalyzerError("UNHANDLED", "Сервис документации не найден")
                    await connection.execute(
                        """
                        UPDATE service
                        SET last_documented_sha = $2
                        WHERE id = $1::uuid
                        """,
                        service_id,
                        head_sha,
                    )
            except AnalyzerError:
                raise
            except Exception:
                raise AnalyzerError("UNHANDLED", "Не удалось записать sha документации") from None
        finally:
            await connection.close()

    async def _apply(self, snapshot: DocumentationSnapshot) -> None:
        connection = await self._connect()
        try:
            try:
                async with connection.transaction():
                    await _write_documentation(connection, snapshot)
            except AnalyzerError:
                raise
            except Exception:
                raise AnalyzerError("UNHANDLED", "Не удалось записать документацию") from None
        finally:
            await connection.close()


async def _write_snapshot(connection: Any, snapshot: IntegrationSnapshot) -> None:
    await connection.execute(
        """
        INSERT INTO graph_node (kind, service_id, tenant_id, label)
        SELECT 'service'::node_kind, $1::uuid, $2::uuid, $3
        WHERE NOT EXISTS (
          SELECT 1 FROM graph_node
          WHERE kind = 'service' AND service_id = $1::uuid
        )
        """,
        snapshot.service_id,
        snapshot.tenant_id,
        snapshot.service_label,
    )
    await connection.execute(
        "DELETE FROM service_database WHERE service_id = $1::uuid",
        snapshot.service_id,
    )
    for database in snapshot.databases:
        await connection.execute(
            """
            INSERT INTO service_database (service_id, engine, name, description)
            VALUES ($1::uuid, $2, $3, $4)
            """,
            snapshot.service_id,
            database.engine,
            database.name,
            database.description_ru,
        )
    await connection.execute(
        "DELETE FROM service_broker_resource WHERE service_id = $1::uuid",
        snapshot.service_id,
    )
    for broker in snapshot.brokers:
        await connection.execute(
            """
            INSERT INTO service_broker_resource (service_id, kind, name, description)
            VALUES ($1::uuid, $2::broker_resource_kind, $3, $4)
            """,
            snapshot.service_id,
            broker.kind,
            broker.name,
            broker.description_ru,
        )
    labels = [f"{database.name} db" for database in snapshot.databases]
    for label in labels:
        await connection.execute(
            """
            INSERT INTO graph_node (kind, tenant_id, owner_service_id, label)
            SELECT 'database'::node_kind, $1::uuid, $2::uuid, $3
            WHERE NOT EXISTS (
              SELECT 1 FROM graph_node
              WHERE kind = 'database' AND owner_service_id = $2::uuid AND label = $3
            )
            """,
            snapshot.tenant_id,
            snapshot.service_id,
            label,
        )
    if labels:
        extras = await connection.fetch(
            """
            SELECT id::text AS id
            FROM graph_node
            WHERE kind = 'database' AND owner_service_id = $1::uuid
              AND NOT (label = ANY($2::text[]))
            """,
            snapshot.service_id,
            labels,
        )
    else:
        extras = await connection.fetch(
            """
            SELECT id::text AS id
            FROM graph_node
            WHERE kind = 'database' AND owner_service_id = $1::uuid
            """,
            snapshot.service_id,
        )
    for extra in extras:
        await connection.execute(
            "UPDATE integration SET target_node_id = NULL WHERE target_node_id = $1::uuid",
            extra["id"],
        )
        await connection.execute("DELETE FROM graph_node WHERE id = $1::uuid", extra["id"])
    await connection.execute(
        "DELETE FROM fingerprint WHERE service_id = $1::uuid",
        snapshot.service_id,
    )
    for fingerprint in snapshot.fingerprints:
        await connection.execute(
            """
            INSERT INTO fingerprint (service_id, kind, value)
            VALUES ($1::uuid, $2::fingerprint_kind, $3)
            ON CONFLICT (service_id, kind, value) DO NOTHING
            """,
            snapshot.service_id,
            fingerprint.kind,
            fingerprint.value,
        )
    for key_env in snapshot.key_env:
        await connection.execute(
            """
            INSERT INTO service_key_env (service_id, source, name, description)
            VALUES ($1::uuid, 'auto'::link_source, $2, $3)
            ON CONFLICT (service_id, name) DO NOTHING
            """,
            snapshot.service_id,
            key_env.name,
            key_env.description_ru,
        )
    existing = await connection.fetch(
        """
        SELECT id::text AS id, kind::text AS kind, sync_mode::text AS sync_mode,
               method, endpoint, fingerprint, direction,
               COALESCE(broker_protocol, '') AS broker_protocol, active
        FROM integration
        WHERE source_service_id = $1::uuid
        """,
        snapshot.service_id,
    )
    available = [dict(row) for row in existing]
    for integration in snapshot.integrations:
        node_id = None
        if integration.kind == "db" and integration.database_name:
            node_id = await connection.fetchval(
                """
                SELECT id::text FROM graph_node
                WHERE kind = 'database' AND owner_service_id = $1::uuid AND label = $2
                """,
                snapshot.service_id,
                f"{integration.database_name} db",
            )
        key = _identity(integration)
        match = next((row for row in available if _row_key(row) == key), None)
        if match is None:
            await connection.execute(
                """
                INSERT INTO integration (
                  source_service_id, target_service_id, target_node_id,
                  kind, sync_mode, method, endpoint, description_ru,
                  contract_kind, contract_ref, code_path, code_start, code_end,
                  confidence, fingerprint, target_alias, broker_protocol, direction,
                  api_style, commit_sha, active
                )
                VALUES (
                  $1::uuid, NULL, $2::uuid,
                  $3::integration_kind, $4::sync_mode, $5, $6, $7,
                  $8::contract_kind, $9, $10, $11, $12,
                  $13::confidence_level, $14, $15, $16, $17,
                  $18, $19, true
                )
                """,
                snapshot.service_id,
                node_id if integration.kind == "db" else None,
                integration.kind,
                integration.sync_mode,
                integration.method,
                integration.endpoint,
                integration.description_ru,
                integration.contract_kind,
                integration.contract_ref,
                integration.code_path,
                integration.code_start,
                integration.code_end,
                integration.confidence,
                integration.fingerprint,
                integration.target_alias,
                integration.broker_protocol,
                integration.direction,
                integration.api_style,
                snapshot.commit_sha,
            )
            continue
        available.remove(match)
        if integration.kind == "db":
            await connection.execute(
                """
                UPDATE integration SET
                  description_ru = $2,
                  confidence = $3::confidence_level,
                  target_alias = $4,
                  code_path = $5,
                  code_start = $6,
                  code_end = $7,
                  contract_kind = $8::contract_kind,
                  contract_ref = $9,
                  endpoint = $10,
                  fingerprint = $11,
                  method = $12,
                  commit_sha = $13,
                  active = true,
                  api_style = NULL,
                  broker_protocol = NULL,
                  direction = 'out',
                  target_node_id = $14::uuid,
                  target_service_id = NULL
                WHERE id = $1::uuid
                """,
                match["id"],
                integration.description_ru,
                integration.confidence,
                integration.target_alias,
                integration.code_path,
                integration.code_start,
                integration.code_end,
                integration.contract_kind,
                integration.contract_ref,
                integration.endpoint,
                integration.fingerprint,
                integration.method,
                snapshot.commit_sha,
                node_id,
            )
        else:
            await connection.execute(
                """
                UPDATE integration SET
                  description_ru = $2,
                  confidence = $3::confidence_level,
                  target_alias = $4,
                  code_path = $5,
                  code_start = $6,
                  code_end = $7,
                  contract_kind = $8::contract_kind,
                  contract_ref = $9,
                  endpoint = $10,
                  fingerprint = $11,
                  method = $12,
                  sync_mode = $13::sync_mode,
                  commit_sha = $14,
                  active = true,
                  api_style = $15,
                  broker_protocol = $16,
                  direction = $17
                WHERE id = $1::uuid
                """,
                match["id"],
                integration.description_ru,
                integration.confidence,
                integration.target_alias,
                integration.code_path,
                integration.code_start,
                integration.code_end,
                integration.contract_kind,
                integration.contract_ref,
                integration.endpoint,
                integration.fingerprint,
                integration.method,
                integration.sync_mode,
                snapshot.commit_sha,
                integration.api_style,
                integration.broker_protocol,
                integration.direction,
            )
    for row in available:
        if row["active"]:
            await connection.execute(
                "UPDATE integration SET active = false WHERE id = $1::uuid",
                row["id"],
            )


def _row_key(row: dict[str, Any]) -> tuple[str, str, str, str, str, str, str]:
    protocol = row["broker_protocol"]
    return (
        str(row["kind"]),
        str(row["sync_mode"]),
        str(row["method"]),
        str(row["endpoint"]),
        str(row["fingerprint"]),
        str(row["direction"]),
        "" if protocol is None else str(protocol),
    )


async def _write_section(connection: Any, section: SectionRecord) -> None:
    section_id = await connection.fetchval(
        """
        INSERT INTO doc_section (service_id, slug, title, body_md, body_hash, commit_sha)
        VALUES ($1::uuid, $2, $3, $4, $5, $6)
        ON CONFLICT (service_id, slug) DO UPDATE SET
          title = EXCLUDED.title,
          body_md = EXCLUDED.body_md,
          body_hash = EXCLUDED.body_hash,
          commit_sha = EXCLUDED.commit_sha
        RETURNING id
        """,
        section.service_id,
        section.slug,
        section.title,
        section.body_md,
        section.body_hash,
        section.commit_sha,
    )
    await connection.execute(
        """
        INSERT INTO doc_section_version (
          section_id, service_id, slug, title, body_md, body_hash, commit_sha, source
        )
        VALUES ($1::uuid, $2::uuid, $3, $4, $5, $6, $7, $8::doc_change_source)
        """,
        section_id,
        section.service_id,
        section.slug,
        section.title,
        section.body_md,
        section.body_hash,
        section.commit_sha,
        section.source,
    )


async def _write_documentation(connection: Any, snapshot: DocumentationSnapshot) -> None:
    locked = await connection.fetchval(
        "SELECT id FROM service WHERE id = $1::uuid FOR UPDATE",
        snapshot.service_id,
    )
    if locked is None:
        raise AnalyzerError("UNHANDLED", "Сервис документации не найден")
    slugs = [section.slug for section in snapshot.sections]
    if snapshot.delete_missing and not slugs:
        raise AnalyzerError("LLM_SCHEMA", "Ответ не содержит разделов")
    if snapshot.delete_missing:
        await connection.execute(
            """
            DELETE FROM doc_chunk
            WHERE section_id IN (
              SELECT id FROM doc_section
              WHERE service_id = $1::uuid AND NOT (slug = ANY($2::text[]))
            )
            """,
            snapshot.service_id,
            slugs,
        )
        await connection.execute(
            """
            DELETE FROM source_ref
            WHERE section_id IN (
              SELECT id FROM doc_section
              WHERE service_id = $1::uuid AND NOT (slug = ANY($2::text[]))
            )
            """,
            snapshot.service_id,
            slugs,
        )
        await connection.execute(
            """
            DELETE FROM doc_section
            WHERE service_id = $1::uuid AND NOT (slug = ANY($2::text[]))
            """,
            snapshot.service_id,
            slugs,
        )
    for section in snapshot.sections:
        section_id = await connection.fetchval(
            """
            INSERT INTO doc_section (
              service_id, slug, title, body_md, body_hash, commit_sha, parent_slug, position
            )
            VALUES ($1::uuid, $2, $3, $4, $5, $6, $7, $8)
            ON CONFLICT (service_id, slug) DO UPDATE SET
              title = EXCLUDED.title,
              body_md = EXCLUDED.body_md,
              body_hash = EXCLUDED.body_hash,
              commit_sha = EXCLUDED.commit_sha,
              parent_slug = CASE
                WHEN $9::boolean THEN EXCLUDED.parent_slug
                ELSE doc_section.parent_slug
              END,
              position = CASE
                WHEN $9::boolean THEN EXCLUDED.position
                ELSE doc_section.position
              END
            RETURNING id
            """,
            snapshot.service_id,
            section.slug,
            section.title,
            section.body_md,
            section.body_hash,
            snapshot.commit_sha,
            section.parent_slug,
            section.position,
            snapshot.replace_layout,
        )
        latest = await connection.fetchrow(
            """
            SELECT title, body_hash, source::text AS source
            FROM doc_section_version
            WHERE section_id = $1::uuid
            ORDER BY created_at DESC, id DESC
            LIMIT 1
            """,
            section_id,
        )
        changed = (
            latest is None
            or str(latest["body_hash"]) != section.body_hash
            or str(latest["title"]) != section.title
            or str(latest["source"]) != snapshot.source
        )
        if changed:
            await connection.execute(
                """
                INSERT INTO doc_section_version (
                  section_id, service_id, slug, title, body_md, body_hash, commit_sha, source
                )
                VALUES ($1::uuid, $2::uuid, $3, $4, $5, $6, $7, $8::doc_change_source)
                """,
                section_id,
                snapshot.service_id,
                section.slug,
                section.title,
                section.body_md,
                section.body_hash,
                snapshot.commit_sha,
                snapshot.source,
            )
        await connection.execute(
            "DELETE FROM source_ref WHERE section_id = $1::uuid",
            section_id,
        )
        for ref in section.source_refs:
            await connection.execute(
                """
                INSERT INTO source_ref (section_id, path, start_line, end_line)
                VALUES ($1::uuid, $2, $3, $4)
                """,
                section_id,
                ref.path,
                ref.start_line,
                ref.end_line,
            )


_CHUNK_SELECT = """
SELECT c.id::text AS id,
       c.service_id::text AS service_id,
       c.kind::text AS kind,
       c.section_id::text AS section_id,
       c.ordinal,
       c.path,
       c.start_line,
       c.end_line,
       c.stable_key,
       c.text,
       c.content_hash,
       c.commit_sha,
       c.embedding_source::text AS embedding_source,
       c.active,
       COALESCE(s.slug, '') AS section_slug,
       COALESCE(s.title, '') AS title
FROM doc_chunk AS c
LEFT JOIN doc_section AS s ON s.id = c.section_id
"""

_SHA = re.compile(r"^[0-9a-f]{40}$")


class ChunkRepository:
    """doc_chunk, job index и outbox job.index одной транзакцией."""

    def __init__(self, dsn: str, *, schema: str = "public") -> None:
        if _SCHEMA_NAME.fullmatch(schema) is None:
            raise ValueError("Имя схемы чанков недопустимо")
        self._dsn = dsn
        self._schema = schema

    def replace(
        self,
        *,
        service_id: str,
        commit_sha: str,
        embedding_source: str,
        chunks: Sequence[ChunkDraft],
        trace_id: str,
    ) -> IndexMessage:
        return asyncio.run(
            self._replace(service_id, commit_sha, embedding_source, tuple(chunks), trace_id)
        )

    def inbox_seen(self, message_id: str) -> bool:
        return asyncio.run(self._inbox_seen(message_id))

    def mark_index_running(self, job_id: str) -> None:
        asyncio.run(self._mark_running(job_id))

    def load_chunk(self, chunk_id: str) -> StoredChunk | None:
        return asyncio.run(self._load_chunk(chunk_id))

    def load_active(self, embedding_source: str) -> tuple[StoredChunk, ...]:
        return asyncio.run(self._load_active(embedding_source))

    def count_active(self, embedding_source: str) -> int:
        return asyncio.run(self._count_active(embedding_source))

    def service_context(self, service_id: str) -> ServiceContext:
        return asyncio.run(self._service_context(service_id))

    def complete_index(
        self,
        job_id: str,
        *,
        upserted: int,
        deleted: int,
        message_id: str,
        trace_id: str,
    ) -> None:
        asyncio.run(self._complete(job_id, upserted, deleted, message_id, trace_id))

    def fail_index(
        self,
        job_id: str,
        error: AnalyzerError,
        *,
        attempt: int,
        max_attempts: int,
    ) -> None:
        asyncio.run(self._fail(job_id, error, attempt, max_attempts))

    async def _connect(self, message: str) -> Any:
        try:
            connection = await asyncpg.connect(self._dsn, timeout=3)
        except Exception:
            raise DatabaseUnreachable() from None
        try:
            await connection.execute(f'SET search_path TO "{self._schema}"')
        except Exception:
            await connection.close()
            raise AnalyzerError("UNHANDLED", message) from None
        return connection

    async def _replace(
        self,
        service_id: str,
        commit_sha: str,
        embedding_source: str,
        chunks: tuple[ChunkDraft, ...],
        trace_id: str,
    ) -> IndexMessage:
        connection = await self._connect("Не удалось записать чанки")
        try:
            try:
                async with connection.transaction():
                    return await _write_chunks(
                        connection,
                        service_id,
                        commit_sha,
                        embedding_source,
                        chunks,
                        trace_id,
                    )
            except AnalyzerError:
                raise
            except Exception as exc:
                if getattr(exc, "sqlstate", None) == "23505":
                    raise AnalyzerError("UNHANDLED", "Уже есть активная индексация") from None
                raise AnalyzerError("UNHANDLED", "Не удалось записать чанки") from None
        finally:
            await connection.close()

    async def _inbox_seen(self, message_id: str) -> bool:
        connection = await self._connect("Не удалось прочитать индекс")
        try:
            try:
                found = await connection.fetchval(
                    """
                    SELECT 1 FROM consumer_inbox
                    WHERE consumer = 'indexer' AND message_id = $1
                    """,
                    message_id,
                )
            except Exception:
                raise AnalyzerError("UNHANDLED", "Не удалось прочитать индекс") from None
        finally:
            await connection.close()
        return found is not None

    async def _mark_running(self, job_id: str) -> None:
        connection = await self._connect("Не удалось обновить индексацию")
        try:
            try:
                result = await connection.execute(
                    """
                    UPDATE job
                    SET status = 'running'::job_status,
                        started_at = COALESCE(started_at, now())
                    WHERE id = $1::uuid
                      AND kind = 'index'::job_kind
                      AND status IN ('queued'::job_status, 'running'::job_status)
                    """,
                    job_id,
                )
            except Exception:
                raise AnalyzerError("UNHANDLED", "Не удалось обновить индексацию") from None
        finally:
            await connection.close()
        if str(result).endswith("0"):
            raise AnalyzerError("UNHANDLED", "Задание индексации не в очереди")

    async def _load_chunk(self, chunk_id: str) -> StoredChunk | None:
        connection = await self._connect("Не удалось прочитать чанк")
        try:
            try:
                row = await connection.fetchrow(_CHUNK_SELECT + " WHERE c.id = $1::uuid", chunk_id)
            except Exception:
                raise AnalyzerError("UNHANDLED", "Не удалось прочитать чанк") from None
        finally:
            await connection.close()
        if row is None:
            return None
        return _stored_chunk(row)

    async def _load_active(self, embedding_source: str) -> tuple[StoredChunk, ...]:
        connection = await self._connect("Не удалось прочитать чанки")
        try:
            try:
                rows = await connection.fetch(
                    _CHUNK_SELECT
                    + """
                    WHERE c.active AND c.embedding_source = $1::embedding_source
                    ORDER BY c.id
                    """,
                    embedding_source,
                )
            except Exception:
                raise AnalyzerError("UNHANDLED", "Не удалось прочитать чанки") from None
        finally:
            await connection.close()
        return tuple(_stored_chunk(row) for row in rows)

    async def _count_active(self, embedding_source: str) -> int:
        connection = await self._connect("Не удалось прочитать чанки")
        try:
            try:
                count = await connection.fetchval(
                    """
                    SELECT count(*) FROM doc_chunk
                    WHERE active AND embedding_source = $1::embedding_source
                    """,
                    embedding_source,
                )
            except Exception:
                raise AnalyzerError("UNHANDLED", "Не удалось прочитать чанки") from None
        finally:
            await connection.close()
        return int(count)

    async def _service_context(self, service_id: str) -> ServiceContext:
        connection = await self._connect("Не удалось прочитать сервис")
        try:
            try:
                row = await connection.fetchrow(
                    """
                    SELECT s.id::text AS id, s.name, s.tenant_id::text AS tenant_id,
                           t.org_id::text AS org_id
                    FROM service AS s
                    JOIN tenant AS t ON t.id = s.tenant_id
                    WHERE s.id = $1::uuid
                    """,
                    service_id,
                )
                aliases = await connection.fetch(
                    """
                    SELECT alias FROM service_alias
                    WHERE service_id = $1::uuid
                    ORDER BY alias
                    """,
                    service_id,
                )
            except Exception:
                raise AnalyzerError("UNHANDLED", "Не удалось прочитать сервис") from None
        finally:
            await connection.close()
        if row is None:
            raise AnalyzerError("UNHANDLED", "Сервис индексации не найден")
        return ServiceContext(
            service_id=str(row["id"]),
            service_name=str(row["name"]),
            tenant_id=str(row["tenant_id"]),
            org_id=str(row["org_id"]),
            aliases=tuple(str(item["alias"]) for item in aliases),
        )

    async def _complete(
        self,
        job_id: str,
        upserted: int,
        deleted: int,
        message_id: str,
        trace_id: str,
    ) -> None:
        del trace_id
        connection = await self._connect("Не удалось завершить индексацию")
        try:
            try:
                async with connection.transaction():
                    service_id, tenant_id = await _index_owner(connection, job_id)
                    result = await connection.execute(
                        """
                        UPDATE job
                        SET status = 'succeeded'::job_status,
                            error_code = NULL,
                            error_message = NULL,
                            finished_at = now()
                        WHERE id = $1::uuid AND kind = 'index'::job_kind
                        """,
                        job_id,
                    )
                    if str(result).endswith("0"):
                        raise AnalyzerError("UNHANDLED", "Не удалось завершить индексацию")
                    await connection.execute(
                        """
                        INSERT INTO outbox (
                          sse_event, aggregate_type, aggregate_id, payload,
                          tenant_id, service_id, state
                        )
                        VALUES (
                          'index.completed', 'job', $1::uuid, $2::jsonb,
                          $3::uuid, $4::uuid, 'published'::outbox_state
                        )
                        """,
                        job_id,
                        json.dumps(
                            {"deleted": deleted, "job_id": job_id, "upserted": upserted},
                            ensure_ascii=False,
                            sort_keys=True,
                            separators=(",", ":"),
                        ),
                        tenant_id,
                        service_id,
                    )
                    await connection.execute(
                        """
                        INSERT INTO consumer_inbox (consumer, message_id)
                        VALUES ('indexer', $1)
                        """,
                        message_id,
                    )
            except AnalyzerError:
                raise
            except Exception:
                raise AnalyzerError("UNHANDLED", "Не удалось завершить индексацию") from None
        finally:
            await connection.close()

    async def _fail(
        self,
        job_id: str,
        error: AnalyzerError,
        attempt: int,
        max_attempts: int,
    ) -> None:
        outcome = settle_failure(
            error,
            attempt,
            max_attempts=max_attempts,
            routing_key="job.index",
        )
        connection = await self._connect("Не удалось записать сбой индексации")
        try:
            try:
                async with connection.transaction():
                    service_id, tenant_id = await _index_owner(connection, job_id)
                    await connection.execute(
                        """
                        UPDATE job
                        SET status = $2::job_status,
                            error_code = $3,
                            error_message = $4,
                            attempt = $5,
                            finished_at = CASE WHEN $6 THEN now() ELSE NULL END
                        WHERE id = $1::uuid AND kind = 'index'::job_kind
                        """,
                        job_id,
                        outcome.status,
                        outcome.error_code,
                        error.message,
                        outcome.attempt,
                        outcome.status == "failed",
                    )
                    event = "job.failed" if outcome.status == "failed" else "job.queued"
                    payload: dict[str, Any] = {"job_id": job_id, "kind": "index"}
                    if outcome.status == "failed":
                        payload["error_code"] = outcome.error_code
                    await connection.execute(
                        """
                        INSERT INTO outbox (
                          sse_event, aggregate_type, aggregate_id, payload,
                          tenant_id, service_id, state
                        )
                        VALUES (
                          $2, 'job', $1::uuid, $3::jsonb,
                          $4::uuid, $5::uuid, 'published'::outbox_state
                        )
                        """,
                        job_id,
                        event,
                        json.dumps(
                            payload, ensure_ascii=False, sort_keys=True, separators=(",", ":")
                        ),
                        tenant_id,
                        service_id,
                    )
            except AnalyzerError:
                raise
            except Exception:
                raise AnalyzerError("UNHANDLED", "Не удалось записать сбой индексации") from None
        finally:
            await connection.close()


def _stored_chunk(row: Any) -> StoredChunk:
    section_id = row["section_id"]
    return StoredChunk(
        chunk_id=str(row["id"]),
        service_id=str(row["service_id"]),
        kind=str(row["kind"]),
        section_id=None if section_id is None else str(section_id),
        ordinal=int(row["ordinal"]),
        path=str(row["path"]),
        start_line=None if row["start_line"] is None else int(row["start_line"]),
        end_line=None if row["end_line"] is None else int(row["end_line"]),
        stable_key=str(row["stable_key"]),
        text=str(row["text"]),
        content_hash=str(row["content_hash"]),
        commit_sha=None if row["commit_sha"] is None else str(row["commit_sha"]),
        embedding_source=str(row["embedding_source"]),
        active=bool(row["active"]),
        section_slug=str(row["section_slug"]),
        title=str(row["title"]),
    )


async def _index_owner(connection: Any, job_id: str) -> tuple[str, str]:
    row = await connection.fetchrow(
        """
        SELECT j.service_id::text AS service_id, s.tenant_id::text AS tenant_id
        FROM job AS j
        JOIN service AS s ON s.id = j.service_id
        WHERE j.id = $1::uuid
        """,
        job_id,
    )
    if row is None:
        raise AnalyzerError("UNHANDLED", "Задание индексации не найдено")
    return str(row["service_id"]), str(row["tenant_id"])


async def _write_chunks(
    connection: Any,
    service_id: str,
    commit_sha: str,
    embedding_source: str,
    chunks: tuple[ChunkDraft, ...],
    trace_id: str,
) -> IndexMessage:
    locked = await connection.fetchval(
        "SELECT tenant_id::text FROM service WHERE id = $1::uuid FOR UPDATE",
        service_id,
    )
    if locked is None:
        raise AnalyzerError("UNHANDLED", "Сервис индексации не найден")
    tenant_id = str(locked)
    existing = await connection.fetch(
        """
        SELECT id::text AS id, kind::text AS kind, stable_key, content_hash, active
        FROM doc_chunk
        WHERE service_id = $1::uuid
        """,
        service_id,
    )
    previous = {(str(row["kind"]), str(row["stable_key"])): row for row in existing}
    new_ids = {item.chunk_id for item in chunks}
    upserts: list[tuple[str, str]] = []
    deletes: list[str] = []
    for row in existing:
        if row["active"] and str(row["id"]) not in new_ids:
            deletes.append(str(row["id"]))
    if deletes:
        await connection.execute(
            """
            UPDATE doc_chunk SET active = false
            WHERE service_id = $1::uuid AND id = ANY($2::uuid[])
            """,
            service_id,
            deletes,
        )
    head = commit_sha if _SHA.fullmatch(commit_sha) else None
    for draft in chunks:
        row = previous.get((draft.kind, draft.stable_key))
        changed = (
            row is None
            or str(row["id"]) != draft.chunk_id
            or str(row["content_hash"]) != draft.content_hash
            or not bool(row["active"])
        )
        if row is not None and str(row["id"]) != draft.chunk_id:
            await connection.execute("DELETE FROM doc_chunk WHERE id = $1::uuid", row["id"])
            if str(row["id"]) not in deletes:
                deletes.append(str(row["id"]))
        if changed:
            upserts.append((draft.chunk_id, draft.content_hash))
        await connection.execute(
            """
            INSERT INTO doc_chunk (
              id, service_id, kind, section_id, ordinal, path, start_line, end_line,
              stable_key, text, content_hash, commit_sha, embedding_source, active
            )
            VALUES (
              $1::uuid, $2::uuid, $3::chunk_kind, $4::uuid, $5, $6, $7, $8,
              $9, $10, $11, $12, $13::embedding_source, true
            )
            ON CONFLICT (service_id, kind, stable_key) DO UPDATE SET
              text = EXCLUDED.text,
              content_hash = EXCLUDED.content_hash,
              commit_sha = EXCLUDED.commit_sha,
              embedding_source = EXCLUDED.embedding_source,
              ordinal = EXCLUDED.ordinal,
              path = EXCLUDED.path,
              start_line = EXCLUDED.start_line,
              end_line = EXCLUDED.end_line,
              section_id = EXCLUDED.section_id,
              active = true
            """,
            draft.chunk_id,
            service_id,
            draft.kind,
            draft.section_id,
            draft.ordinal,
            draft.path,
            draft.start_line,
            draft.end_line,
            draft.stable_key,
            draft.text,
            draft.content_hash,
            head,
            embedding_source,
        )
    ordered_upserts = tuple(sorted(upserts))
    ordered_deletes = tuple(sorted(set(deletes)))
    if not ordered_upserts and not ordered_deletes:
        return IndexMessage(
            job_id="",
            service_id=service_id,
            attempt=1,
            embedding_source=embedding_source,
            full_rebuild=False,
            upserts=(),
            deletes=(),
            trace_id=trace_id,
        )
    job_id = await connection.fetchval(
        """
        INSERT INTO job (service_id, kind, status, attempt, head_sha)
        VALUES ($1::uuid, 'index'::job_kind, 'queued'::job_status, 1, $2)
        RETURNING id::text
        """,
        service_id,
        head,
    )
    message = IndexMessage(
        job_id=str(job_id),
        service_id=service_id,
        attempt=1,
        embedding_source=embedding_source,
        full_rebuild=False,
        upserts=ordered_upserts,
        deletes=ordered_deletes,
        trace_id=trace_id,
    )
    await connection.execute(
        """
        INSERT INTO outbox (
          exchange, routing_key, aggregate_type, aggregate_id, payload,
          tenant_id, service_id, state
        )
        VALUES (
          'daas.jobs', 'job.index', 'job', $1::uuid, $2::jsonb,
          $3::uuid, $4::uuid, 'pending'::outbox_state
        )
        """,
        message.job_id,
        json.dumps(message.document(), ensure_ascii=False, sort_keys=True, separators=(",", ":")),
        tenant_id,
        service_id,
    )
    return message


class JobRunRepository:
    """Статус job, heartbeat и outbox одной транзакцией. Своего reaper нет."""

    def __init__(self, dsn: str, *, schema: str = "public") -> None:
        if _SCHEMA_NAME.fullmatch(schema) is None:
            raise ValueError("Имя схемы job недопустимо")
        self._dsn = dsn
        self._schema = schema

    def begin(
        self,
        job_id: str,
        now: datetime,
        *,
        service_id: str,
        tenant_id: str,
        kind: str,
    ) -> JobClaim:
        return asyncio.run(self._begin(job_id, now, service_id, tenant_id, kind))

    def job_status(self, job_id: str) -> str:
        return asyncio.run(self._job_status(job_id))

    def write_heartbeat(self, job_id: str, now: datetime) -> bool:
        return asyncio.run(self._write_heartbeat(job_id, now))

    def mark_waiting_llm(
        self,
        *,
        job_id: str,
        service_id: str,
        tenant_id: str,
        kind: str,
        step_code: str,
        now: datetime,
    ) -> bool:
        return asyncio.run(
            self._mark_waiting_llm(
                job_id=job_id,
                service_id=service_id,
                tenant_id=tenant_id,
                kind=kind,
                step_code=step_code,
                now=now,
            )
        )

    def step_status(self, job_id: str, step_code: str) -> str | None:
        return asyncio.run(self._step_status(job_id, step_code))

    def resume_if_waiting(self, job_id: str, now: datetime) -> bool:
        return asyncio.run(self._resume_if_waiting(job_id, now))

    def settle(
        self,
        *,
        job_id: str,
        service_id: str,
        tenant_id: str,
        kind: str,
        routing_key: str,
        payload: Mapping[str, Any],
        error: AnalyzerError,
        max_attempts: int,
        now: datetime,
    ) -> FailureOutcome | None:
        return asyncio.run(
            self._settle(
                job_id=job_id,
                service_id=service_id,
                tenant_id=tenant_id,
                kind=kind,
                routing_key=routing_key,
                payload=payload,
                error=error,
                max_attempts=max_attempts,
                now=now,
            )
        )

    def load_service(self, service_id: str) -> ServiceGitTarget | None:
        return asyncio.run(self._load_service(service_id))

    async def _connect(self) -> Any:
        try:
            connection = await asyncpg.connect(self._dsn, timeout=3)
        except Exception:
            raise DatabaseUnreachable() from None
        try:
            await connection.execute(f'SET search_path TO "{self._schema}"')
        except Exception:
            await connection.close()
            raise AnalyzerError("UNHANDLED", "Не удалось открыть схему job") from None
        return connection

    async def _begin(
        self,
        job_id: str,
        now: datetime,
        service_id: str,
        tenant_id: str,
        kind: str,
    ) -> JobClaim:
        connection = await self._connect()
        try:
            async with connection.transaction():
                row = await connection.fetchrow(
                    """
                    SELECT job.status::text AS status,
                           job.attempt,
                           job.service_id::text AS service_id,
                           service.tenant_id::text AS tenant_id
                    FROM job
                    JOIN service ON service.id = job.service_id
                    WHERE job.id = $1::uuid
                    FOR UPDATE OF job
                    """,
                    job_id,
                )
                if row is None:
                    return JobClaim(status="missing", attempt=1, run=False, ack=False)
                if row["service_id"] != service_id or row["tenant_id"] != tenant_id:
                    return JobClaim(
                        status=row["status"],
                        attempt=int(row["attempt"]),
                        run=False,
                        ack=False,
                    )
                claim = plan_claim(str(row["status"]), int(row["attempt"]))
                if row["status"] == "queued":
                    await connection.execute(
                        """
                        UPDATE job
                        SET status = 'running'::job_status,
                            heartbeat_at = $2,
                            started_at = COALESCE(started_at, $2)
                        WHERE id = $1::uuid
                        """,
                        job_id,
                        now,
                    )
                    await self._insert(
                        connection,
                        started_record(
                            job_id=job_id,
                            service_id=service_id,
                            tenant_id=tenant_id,
                            kind=kind,
                        ),
                    )
                elif row["status"] in ACTIVE:
                    await connection.execute(
                        """
                        UPDATE job
                        SET heartbeat_at = $2
                        WHERE id = $1::uuid
                          AND status::text IN ('running', 'waiting_llm')
                        """,
                        job_id,
                        now,
                    )
                return claim
        finally:
            await connection.close()

    async def _job_status(self, job_id: str) -> str:
        connection = await self._connect()
        try:
            value = await connection.fetchval(
                "SELECT status::text FROM job WHERE id = $1::uuid",
                job_id,
            )
        finally:
            await connection.close()
        if value is None:
            return ""
        return str(value)

    async def _write_heartbeat(self, job_id: str, now: datetime) -> bool:
        connection = await self._connect()
        try:
            row = await connection.fetchrow(
                """
                UPDATE job
                SET heartbeat_at = $2
                WHERE id = $1::uuid
                  AND status::text IN ('running', 'waiting_llm')
                RETURNING id
                """,
                job_id,
                now,
            )
        finally:
            await connection.close()
        return row is not None

    async def _mark_waiting_llm(
        self,
        *,
        job_id: str,
        service_id: str,
        tenant_id: str,
        kind: str,
        step_code: str,
        now: datetime,
    ) -> bool:
        del kind
        connection = await self._connect()
        try:
            async with connection.transaction():
                row = await connection.fetchrow(
                    """
                    SELECT status::text AS status
                    FROM job
                    WHERE id = $1::uuid
                    FOR UPDATE
                    """,
                    job_id,
                )
                if row is None or row["status"] not in ACTIVE:
                    return False
                if step_code in STEP_CODES:
                    current = await connection.fetchval(
                        """
                        SELECT status::text
                        FROM job_step
                        WHERE job_id = $1::uuid AND step_code = $2::step_code
                        """,
                        job_id,
                        step_code,
                    )
                    if current == "succeeded":
                        return False
                    await connection.execute(
                        """
                        INSERT INTO job_step (
                            job_id, service_id, step_code, status, output,
                            token_usage, started_at
                        )
                        VALUES (
                            $1::uuid, $2::uuid, $3::step_code, 'running'::step_status,
                            '{}'::jsonb, 0, $4
                        )
                        ON CONFLICT (job_id, step_code) DO UPDATE SET
                            status = 'running'::step_status,
                            started_at = COALESCE(job_step.started_at, EXCLUDED.started_at)
                        WHERE job_step.status::text <> 'succeeded'
                        """,
                        job_id,
                        service_id,
                        step_code,
                        now,
                    )
                await connection.execute(
                    """
                    UPDATE job
                    SET status = 'waiting_llm'::job_status,
                        heartbeat_at = $2
                    WHERE id = $1::uuid
                      AND status::text IN ('running', 'waiting_llm')
                    """,
                    job_id,
                    now,
                )
                await self._insert(
                    connection,
                    waiting_record(
                        job_id=job_id,
                        service_id=service_id,
                        tenant_id=tenant_id,
                        step_code=step_code,
                    ),
                )
                return True
        finally:
            await connection.close()

    async def _step_status(self, job_id: str, step_code: str) -> str | None:
        if step_code not in STEP_CODES:
            return None
        connection = await self._connect()
        try:
            value = await connection.fetchval(
                """
                SELECT status::text
                FROM job_step
                WHERE job_id = $1::uuid AND step_code = $2::step_code
                """,
                job_id,
                step_code,
            )
        finally:
            await connection.close()
        if value is None:
            return None
        return str(value)

    async def _resume_if_waiting(self, job_id: str, now: datetime) -> bool:
        connection = await self._connect()
        try:
            row = await connection.fetchrow(
                """
                UPDATE job
                SET status = 'running'::job_status,
                    heartbeat_at = $2
                WHERE id = $1::uuid
                  AND status::text = 'waiting_llm'
                RETURNING id
                """,
                job_id,
                now,
            )
        finally:
            await connection.close()
        return row is not None

    async def _settle(
        self,
        *,
        job_id: str,
        service_id: str,
        tenant_id: str,
        kind: str,
        routing_key: str,
        payload: Mapping[str, Any],
        error: AnalyzerError,
        max_attempts: int,
        now: datetime,
    ) -> FailureOutcome | None:
        connection = await self._connect()
        try:
            async with connection.transaction():
                row = await connection.fetchrow(
                    """
                    SELECT status::text AS status, attempt
                    FROM job
                    WHERE id = $1::uuid
                    FOR UPDATE
                    """,
                    job_id,
                )
                if row is None:
                    return None
                plan = plan_failure(
                    status=str(row["status"]),
                    attempt=int(row["attempt"]),
                    error=error,
                    max_attempts=max_attempts,
                    routing_key=routing_key,
                    job_id=job_id,
                    service_id=service_id,
                    tenant_id=tenant_id,
                    kind=kind,
                    payload=payload,
                )
                if plan is None:
                    return None
                updated = await connection.fetchrow(
                    """
                    UPDATE job
                    SET status = $2::job_status,
                        error_code = $3,
                        error_message = $4,
                        attempt = $5,
                        finished_at = $6
                    WHERE id = $1::uuid
                      AND status::text IN ('running', 'waiting_llm')
                    RETURNING id
                    """,
                    job_id,
                    plan.outcome.status,
                    plan.outcome.error_code,
                    error.message,
                    plan.outcome.attempt,
                    now if plan.outcome.status == "failed" else None,
                )
                if updated is None:
                    return None
                for record in plan.records:
                    await self._insert(connection, record)
                return plan.outcome
        finally:
            await connection.close()

    async def _load_service(self, service_id: str) -> ServiceGitTarget | None:
        connection = await self._connect()
        try:
            row = await connection.fetchrow(
                """
                SELECT repo_url,
                       repo_path,
                       target_branch,
                       target_branch_source::text AS target_branch_source
                FROM service
                WHERE id = $1::uuid
                """,
                service_id,
            )
        finally:
            await connection.close()
        if row is None:
            return None
        return ServiceGitTarget(
            repo_url=str(row["repo_url"]),
            repo_path=str(row["repo_path"]),
            target_branch=str(row["target_branch"]),
            target_branch_source=str(row["target_branch_source"]),
        )

    async def _insert(self, connection: Any, record: OutboxInsert) -> None:
        await connection.execute(
            """
            INSERT INTO outbox (
                exchange, routing_key, sse_event, expiration_ms,
                aggregate_type, aggregate_id, payload,
                tenant_id, service_id, state
            )
            VALUES (
                $1, $2, $3, $4,
                $5, $6::uuid, $7::jsonb,
                $8::uuid, $9::uuid, $10::outbox_state
            )
            """,
            record.exchange,
            record.routing_key,
            record.sse_event,
            record.expiration_ms,
            record.aggregate_type,
            record.aggregate_id,
            json.dumps(record.payload, ensure_ascii=False),
            record.tenant_id,
            record.service_id,
            record.state,
        )


def ensure_schema_migrations(dsn: str) -> None:
    """Поднимает MigrationsMissing, если таблицы нет. Ошибка связи без DSN."""

    try:
        exists = asyncio.run(_schema_migrations_exists(dsn))
    except Exception:
        # Текст драйвера может содержать DSN. Наружу уходит фиксированная фраза.
        raise DatabaseUnreachable() from None
    if not exists:
        raise MigrationsMissing()
