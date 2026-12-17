"""Проверка схемы и доступ к PostgreSQL."""

from __future__ import annotations

import asyncio
import json
import re
from collections.abc import Sequence
from typing import Any

import asyncpg

from daas_analyzer.domain.errors import AnalyzerError, MigrationsMissing
from daas_analyzer.domain.models import (
    ApiContractRecord,
    ApiOperationRecord,
    StackComponent,
    StepCheckpoint,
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


def ensure_schema_migrations(dsn: str) -> None:
    """Поднимает MigrationsMissing, если таблицы нет. Ошибка связи без DSN."""

    try:
        exists = asyncio.run(_schema_migrations_exists(dsn))
    except Exception:
        # Текст драйвера может содержать DSN. Наружу уходит фиксированная фраза.
        raise DatabaseUnreachable() from None
    if not exists:
        raise MigrationsMissing()
