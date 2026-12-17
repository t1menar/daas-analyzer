"""Доменные ошибки с кодом SCREAMING_SNAKE."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass

from daas_analyzer.domain.models import JobCheckpoint, LlmCall


class AnalyzerError(Exception):
    """Ошибка с устойчивым кодом. Текст на русском и без секретов."""

    def __init__(self, code: str, message: str) -> None:
        self.code = code
        self.message = message
        super().__init__(message)


class LlmFailure(AnalyzerError):
    """Сбой вызова модели. Журнал вызовов уже случившихся HTTP-запросов."""

    def __init__(self, code: str, message: str, calls: Sequence[LlmCall] = ()) -> None:
        super().__init__(code, message)
        self.calls = tuple(calls)


class LlmAuth(LlmFailure):
    """401 или 403. Повтора и смены модели нет."""

    def __init__(
        self,
        message: str = "Провайдер отклонил ключ модели",
        calls: Sequence[LlmCall] = (),
    ) -> None:
        super().__init__("LLM_AUTH", message, calls)


class LlmSchema(LlmFailure):
    """Схема не прошла бюджет повторов ANALYSIS и FALLBACK."""

    def __init__(
        self,
        message: str = "Ответ модели не прошёл схему",
        calls: Sequence[LlmCall] = (),
    ) -> None:
        super().__init__("LLM_SCHEMA", message, calls)


class LlmTransport(LlmFailure):
    """Транспорт первичной модели и FALLBACK исчерпан."""

    def __init__(
        self,
        message: str = "Транспорт модели исчерпал повторы",
        calls: Sequence[LlmCall] = (),
    ) -> None:
        super().__init__("LLM_TRANSPORT", message, calls)


class EmbeddingFailed(LlmFailure):
    """Эмбеддинг не получен после транспортных попыток."""

    def __init__(
        self,
        message: str = "Эмбеддинг не получен",
        calls: Sequence[LlmCall] = (),
    ) -> None:
        super().__init__("EMBEDDING_FAILED", message, calls)


class EmbeddingDimMismatch(LlmFailure):
    """Длина вектора не равна DAAS_EMBEDDING_DIM."""

    def __init__(
        self,
        message: str = "Длина вектора эмбеддинга не совпала с ожидаемой",
        calls: Sequence[LlmCall] = (),
    ) -> None:
        super().__init__("EMBEDDING_DIM_MISMATCH", message, calls)


class StepTokenCeiling(AnalyzerError):
    """Шаг превысил свой потолок токенов."""

    def __init__(self, message: str = "Шаг превысил потолок токенов") -> None:
        super().__init__("STEP_TOKEN_CEILING", message)


class TokenBudgetExceeded(AnalyzerError):
    """Job превысил бюджет токенов."""

    def __init__(self, message: str = "Превышен бюджет токенов job") -> None:
        super().__init__("TOKEN_BUDGET_EXCEEDED", message)


class RussianRatio(AnalyzerError):
    """Доля кириллицы вне кода ниже 0.5 при 20 и более буквах."""

    def __init__(self, message: str = "Доля кириллицы в разделе ниже 0.5") -> None:
        super().__init__("RUSSIAN_RATIO", message)


class SourceRefMissing(AnalyzerError):
    """Файл из source_ref отсутствует в клоне."""

    def __init__(self, message: str = "Файл из source_ref не найден в клоне") -> None:
        super().__init__("SOURCE_REF_MISSING", message)


class EmbeddingSourceMismatch(AnalyzerError):
    """Источник вектора не совпал с коллекцией или с режимом процесса."""

    def __init__(self, message: str = "Источник эмбеддинга не совпал с коллекцией") -> None:
        super().__init__("EMBEDDING_SOURCE_MISMATCH", message)


class IndexCountMismatch(AnalyzerError):
    """Сверка числа точек полной переиндексации не сошлась."""

    def __init__(self, message: str = "Число точек не совпало с числом чанков") -> None:
        super().__init__("INDEX_COUNT_MISMATCH", message)


class IndexAliasMoved(AnalyzerError):
    """Алиас сменился, пока полная переиндексация писала новую коллекцию."""

    def __init__(
        self,
        message: str = "Алиас коллекции сменился во время переиндексации",
    ) -> None:
        super().__init__("INDEX_ALIAS_MOVED", message)


class GitClone(AnalyzerError):
    """clone или ls-remote завершился ошибкой. temporary - таймаут или обрыв."""

    def __init__(self, message: str, *, temporary: bool) -> None:
        super().__init__("GIT_CLONE", message)
        self.temporary = temporary


class GitAuth(AnalyzerError):
    """Хост отверг учётные данные. attempt не растёт."""

    def __init__(self, message: str = "Хост отверг учётные данные git") -> None:
        super().__init__("GIT_AUTH", message)


class GitBranchNotFound(AnalyzerError):
    """В ls-remote нет целевой ветки. Дата коммита не пишется."""

    def __init__(self, message: str = "Целевая ветка не найдена") -> None:
        super().__init__("GIT_BRANCH_NOT_FOUND", message)


class GitCredential(AnalyzerError):
    """GET git-credential не дал токен. temporary - 500, таймаут или обрыв."""

    def __init__(self, message: str, *, temporary: bool) -> None:
        super().__init__("GIT_CREDENTIAL", message)
        self.temporary = temporary


class ConfigInvalid(AnalyzerError):
    """Окружение не разобралось. Процесс выходит до очереди."""

    def __init__(self, message: str) -> None:
        super().__init__("CONFIG_INVALID", message)


class MigrationsMissing(AnalyzerError):
    """Нет таблицы schema_migrations. Процесс выходит до очереди."""

    def __init__(self, message: str = "Таблица schema_migrations не найдена") -> None:
        super().__init__("MIGRATIONS_MISSING", message)


_KNOWN_CODES = frozenset(
    {
        "GIT_CLONE",
        "GIT_CREDENTIAL",
        "GIT_BRANCH_NOT_FOUND",
        "GIT_AUTH",
        "LLM_AUTH",
        "LLM_SCHEMA",
        "LLM_TRANSPORT",
        "STEP_TOKEN_CEILING",
        "TOKEN_BUDGET_EXCEEDED",
        "EMBEDDING_FAILED",
        "EMBEDDING_DIM_MISMATCH",
        "EMBEDDING_SOURCE_MISMATCH",
        "INDEX_COUNT_MISMATCH",
        "INDEX_ALIAS_MOVED",
        "SOURCE_REF_MISSING",
        "UNHANDLED",
        "RUSSIAN_RATIO",
        "JOB_STALE",
        "MIGRATIONS_MISSING",
        "CONFIG_INVALID",
    }
)

_PERMANENT_CODES = frozenset(
    {
        "GIT_AUTH",
        "GIT_BRANCH_NOT_FOUND",
        "LLM_AUTH",
        "LLM_SCHEMA",
        "TOKEN_BUDGET_EXCEEDED",
        "STEP_TOKEN_CEILING",
        "RUSSIAN_RATIO",
        "EMBEDDING_DIM_MISMATCH",
        "EMBEDDING_SOURCE_MISMATCH",
        "INDEX_COUNT_MISMATCH",
        "INDEX_ALIAS_MOVED",
        "SOURCE_REF_MISSING",
    }
)


@dataclass(frozen=True)
class FailureOutcome:
    """Куда воркер кладет job после ошибки, уже после ack брокера."""

    status: str
    error_code: str
    attempt: int
    exchange: str
    routing_key: str
    sse_event: str
    expiration_ms: int | None = None


_RETRY_PAUSE_MS = {2: 10000, 3: 30000, 4: 120000, 5: 600000}


def failure_is_permanent(error: AnalyzerError) -> bool:
    """Постоянная ошибка не увеличивает attempt. GIT_CLONE зависит от причины."""

    if error.code in {"GIT_CLONE", "GIT_CREDENTIAL"}:
        return not bool(getattr(error, "temporary", False))
    return error.code in _PERMANENT_CODES


def settle_failure(
    error: AnalyzerError,
    attempt: int,
    *,
    max_attempts: int,
    routing_key: str = "job.init",
) -> FailureOutcome:
    """Класс ошибки из errors.md: failed без роста attempt или queued и attempt+1."""

    code = error.code if error.code in _KNOWN_CODES else "UNHANDLED"
    permanent = code != "UNHANDLED" and failure_is_permanent(error)
    if permanent or attempt >= max_attempts:
        return FailureOutcome(
            status="failed",
            error_code=code,
            attempt=attempt,
            exchange="daas.dlx",
            routing_key="dlq.job",
            sse_event="job.failed",
            expiration_ms=None,
        )
    nxt = attempt + 1
    return FailureOutcome(
        status="queued",
        error_code=code,
        attempt=nxt,
        exchange="daas.retry",
        routing_key=routing_key,
        sse_event="job.queued",
        expiration_ms=_RETRY_PAUSE_MS[nxt],
    )


def apply_failure(
    job: JobCheckpoint,
    error: AnalyzerError,
    *,
    max_attempts: int,
    routing_key: str,
) -> JobCheckpoint:
    """Записывает исход в тот же job и не трогает чужие чекпоинты."""

    outcome = settle_failure(
        error,
        job.attempt,
        max_attempts=max_attempts,
        routing_key=routing_key,
    )
    job.status = outcome.status
    job.error_code = outcome.error_code
    job.attempt = outcome.attempt
    job.exchange = outcome.exchange
    job.routing_key = outcome.routing_key
    job.sse_event = outcome.sse_event
    return job
