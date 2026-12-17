"""Проверка схемы и доступ к PostgreSQL."""

from __future__ import annotations

import asyncio

import asyncpg

from daas_analyzer.domain.errors import MigrationsMissing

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


def ensure_schema_migrations(dsn: str) -> None:
    """Поднимает MigrationsMissing, если таблицы нет. Ошибка связи без DSN."""

    try:
        exists = asyncio.run(_schema_migrations_exists(dsn))
    except Exception:
        # Текст драйвера может содержать DSN. Наружу уходит фиксированная фраза.
        raise DatabaseUnreachable() from None
    if not exists:
        raise MigrationsMissing()
