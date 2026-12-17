"""Доменные модели документов, шагов и журнала LLM."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from typing import Any


@dataclass(frozen=True)
class LlmCall:
    """Один HTTP-вызов роли. В журнал попадает и неуспешный."""

    role: str
    model: str
    schema_name: str
    http_status: int | None
    attempt: int


@dataclass
class StepCheckpoint:
    """Чекпоинт шага. succeeded с тем же input_hash модель не вызывает."""

    step_code: str
    status: str
    output: dict[str, Any]
    token_usage: int
    calls: tuple[LlmCall, ...]
    input_hash: str | None = None
    error_code: str | None = None
    error_message: str | None = None
    started_at: datetime | None = None
    finished_at: datetime | None = None


@dataclass(frozen=True)
class StackComponent:
    """Технология паспорта. Пустая version значит, что манифест не назвал версию."""

    name: str
    version: str


@dataclass(frozen=True)
class ApiContractRecord:
    """Разобранный контракт для api_contract. spec это JSON-проекция, не текст ответа LLM."""

    kind: str
    name: str
    spec: dict[str, Any]


@dataclass(frozen=True)
class ApiOperationRecord:
    """Операция для api_operation. kind здесь openapi, proto или asyncapi."""

    kind: str
    method: str
    path_or_name: str
    summary: str
    code_path: str | None
    code_start: int | None
    code_end: int | None
    contract_kind: str | None
    contract_name: str | None


@dataclass(frozen=True)
class ServiceGitState:
    """Итог подготовки git. Секрета и URL с userinfo здесь нет."""

    target_branch: str
    target_branch_source: str
    archived: bool
    archived_known: bool
    last_commit_at: datetime | None
    commit_sha: str
    staleness: str
    staleness_reason: str | None


@dataclass(frozen=True)
class StoredIntegration:
    """Одна связь после правил шага. Значения env сюда не входят."""

    kind: str
    sync_mode: str
    method: str
    endpoint: str
    description_ru: str
    fingerprint: str
    target_alias: str
    confidence: str
    direction: str
    broker_protocol: str | None = None
    api_style: str | None = None
    code_path: str | None = None
    code_start: int | None = None
    code_end: int | None = None
    contract_kind: str | None = None
    contract_ref: str | None = None
    database_name: str | None = None


@dataclass(frozen=True)
class StoredDatabase:
    """База из ответа integrations."""

    engine: str
    name: str
    description_ru: str


@dataclass(frozen=True)
class StoredBroker:
    """Очередь или топик из ответа integrations."""

    kind: str
    name: str
    description_ru: str


@dataclass(frozen=True)
class StoredFingerprint:
    """Отпечаток сервиса или цели."""

    kind: str
    value: str


@dataclass(frozen=True)
class StoredKeyEnv:
    """Имя переменной и описание. Значения нет."""

    name: str
    description_ru: str


@dataclass(frozen=True)
class IntegrationSnapshot:
    """Снимок, который репозиторий пишет одной транзакцией."""

    tenant_id: str
    service_id: str
    service_label: str
    commit_sha: str
    integrations: tuple[StoredIntegration, ...]
    databases: tuple[StoredDatabase, ...]
    brokers: tuple[StoredBroker, ...]
    fingerprints: tuple[StoredFingerprint, ...]
    key_env: tuple[StoredKeyEnv, ...]


@dataclass(frozen=True)
class SectionRecord:
    """Раздел документации. body_md хранится как прислали, включая Mermaid."""

    service_id: str
    slug: str
    title: str
    body_md: str
    body_hash: str
    commit_sha: str
    source: str


@dataclass(frozen=True)
class SourceAnchor:
    """Файл и строки, на которые опирается раздел."""

    path: str
    start_line: int
    end_line: int


@dataclass(frozen=True)
class StoredSection:
    """Раздел, который репозиторий пишет в doc_section."""

    slug: str
    title: str
    body_md: str
    body_hash: str
    parent_slug: str | None
    position: int
    source_refs: tuple[SourceAnchor, ...]


@dataclass(frozen=True)
class DocumentationSnapshot:
    """Набор разделов одной транзакции. delete_missing только у реанализа."""

    service_id: str
    commit_sha: str
    source: str
    sections: tuple[StoredSection, ...]
    delete_missing: bool
    replace_layout: bool


@dataclass(frozen=True)
class ChunkDraft:
    """Чанк до записи. id уже UUIDv5, текст вырезан из раздела или файла."""

    chunk_id: str
    kind: str
    section_id: str | None
    ordinal: int
    path: str
    start_line: int | None
    end_line: int | None
    stable_key: str
    text: str
    content_hash: str


@dataclass(frozen=True)
class StoredChunk:
    """Строка doc_chunk вместе с подписью раздела для payload Qdrant."""

    chunk_id: str
    service_id: str
    kind: str
    section_id: str | None
    ordinal: int
    path: str
    start_line: int | None
    end_line: int | None
    stable_key: str
    text: str
    content_hash: str
    commit_sha: str | None
    embedding_source: str
    active: bool
    section_slug: str
    title: str


@dataclass(frozen=True)
class ServiceContext:
    """Паспорт, который попадает в payload точки. Секретов нет."""

    service_id: str
    service_name: str
    tenant_id: str
    org_id: str
    aliases: tuple[str, ...]


@dataclass(frozen=True)
class IndexMessage:
    """Тело job.index. job_id пустой, если пачка upsert и delete пустая."""

    job_id: str
    service_id: str
    attempt: int
    embedding_source: str
    full_rebuild: bool
    upserts: tuple[tuple[str, str], ...]
    deletes: tuple[str, ...]
    trace_id: str

    def document(self) -> dict[str, Any]:
        """Объект AsyncAPI IndexJob."""

        return {
            "attempt": self.attempt,
            "deletes": list(self.deletes),
            "embedding_source": self.embedding_source,
            "full_rebuild": self.full_rebuild,
            "job_id": self.job_id,
            "service_id": self.service_id,
            "trace_id": self.trace_id,
            "upserts": [
                {"chunk_id": chunk_id, "content_hash": digest} for chunk_id, digest in self.upserts
            ],
        }


@dataclass
class JobCheckpoint:
    """Состояние job в памяти воркера. Секретов не хранит.

    triage_class и affected_sections заполняет шаг triage.
    Пока diff не классифицирован, оба поля пустые.
    """

    attempt: int = 1
    status: str = "running"
    error_code: str | None = None
    token_usage: int = 0
    steps: dict[str, StepCheckpoint] = field(default_factory=dict)
    exchange: str = ""
    routing_key: str = ""
    sse_event: str = ""
    job_id: str = ""
    service_id: str = ""
    triage_class: str = ""
    affected_sections: tuple[str, ...] = ()


@dataclass(frozen=True)
class ServiceGitTarget:
    """Адрес клона из строки service. Токена здесь нет."""

    repo_url: str
    repo_path: str
    target_branch: str
    target_branch_source: str


@dataclass(frozen=True)
class InitMessage:
    """Команда job.init. Поля совпадают со схемой AsyncAPI InitJob."""

    job_id: str
    service_id: str
    tenant_id: str
    kind: str
    attempt: int
    trace_id: str

    def payload(self) -> dict[str, Any]:
        return {
            "job_id": self.job_id,
            "service_id": self.service_id,
            "tenant_id": self.tenant_id,
            "kind": self.kind,
            "attempt": self.attempt,
            "trace_id": self.trace_id,
        }


@dataclass(frozen=True)
class JobClaim:
    """Решение после транзакции running. ack только если чекпоинт зафиксирован."""

    status: str
    attempt: int
    run: bool
    ack: bool


@dataclass(frozen=True)
class OutboxInsert:
    """Одна строка outbox: либо брокер, либо SSE."""

    exchange: str | None
    routing_key: str | None
    sse_event: str | None
    expiration_ms: int | None
    payload: dict[str, Any]
    state: str
    aggregate_type: str
    aggregate_id: str
    tenant_id: str | None
    service_id: str | None
