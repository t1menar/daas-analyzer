"""Доменные ошибки с кодом SCREAMING_SNAKE."""

from __future__ import annotations


class AnalyzerError(Exception):
    """Ошибка с устойчивым кодом. Текст на русском и без секретов."""

    def __init__(self, code: str, message: str) -> None:
        self.code = code
        self.message = message
        super().__init__(message)


class ConfigInvalid(AnalyzerError):
    """Окружение не разобралось. Процесс выходит до очереди."""

    def __init__(self, message: str) -> None:
        super().__init__("CONFIG_INVALID", message)


class MigrationsMissing(AnalyzerError):
    """Нет таблицы schema_migrations. Процесс выходит до очереди."""

    def __init__(self, message: str = "Таблица schema_migrations не найдена") -> None:
        super().__init__("MIGRATIONS_MISSING", message)
