"""Запись точек в Qdrant: частичная пачка и полная переиндексация."""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Protocol

import httpx

from daas_analyzer.domain.errors import (
    AnalyzerError,
    EmbeddingSourceMismatch,
    IndexAliasMoved,
    IndexCountMismatch,
)
from daas_analyzer.domain.models import IndexMessage, ServiceContext, StoredChunk
from daas_analyzer.llm.client import LlmClient
from daas_analyzer.llm.embed import deterministic_sparse, embedding_source_name
from daas_analyzer.log import get_logger

_NAME = re.compile(r"^[A-Za-z0-9_]+$")
_KEYWORD_FIELDS = (
    "org_id",
    "tenant_id",
    "service_id",
    "kind",
    "section_id",
    "path",
    "embedding_source",
    "service_name",
    "aliases",
    "language",
)
_CODE_LANGUAGE = {
    ".go": "go",
    ".py": "python",
    ".java": "java",
    ".kt": "kotlin",
    ".kts": "kotlin",
    ".ts": "typescript",
    ".tsx": "tsx",
    ".mts": "typescript",
    ".cts": "typescript",
    ".js": "javascript",
    ".jsx": "javascript",
    ".mjs": "javascript",
    ".cjs": "javascript",
}


class PointSink(Protocol):
    """Куда писать вектор. Вызов не происходит, если эмбеддинг отвергнут."""

    def upsert(self, point_id: str, vector: Sequence[float]) -> None:
        """Сохраняет одну точку."""


class VectorIndex(Protocol):
    """Операции Qdrant без правил индексации."""

    def alias_target(self, alias: str) -> str | None:
        """Имя физической коллекции алиаса или None."""

    def create_collection(self, name: str) -> None:
        """Создаёт коллекцию и payload-индексы."""

    def delete_collection(self, name: str) -> None:
        """Удаляет коллекцию. Повторный вызов не ошибка."""

    def switch_alias(self, alias: str, collection: str) -> None:
        """Переключает алиас на коллекцию одной операцией."""

    def fetch_payload(self, collection: str, point_id: str) -> Mapping[str, Any] | None:
        """Payload точки или None, если точки нет."""

    def upsert_point(
        self,
        collection: str,
        point_id: str,
        dense: Sequence[float],
        sparse_indices: Sequence[int],
        sparse_values: Sequence[float],
        payload: Mapping[str, Any],
    ) -> None:
        """Пишет одну точку с dense и sparse."""

    def delete_points(self, collection: str, ids: Sequence[str]) -> None:
        """Удаляет точки по id и не трогает остальные."""

    def count_points(self, collection: str) -> int:
        """Точное число точек коллекции."""


class IndexStore(Protocol):
    """Чтение чанков и статус job index. SQL здесь нет."""

    def inbox_seen(self, message_id: str) -> bool:
        """Сообщение уже обработано потребителем indexer."""

    def mark_index_running(self, job_id: str) -> None:
        """Переводит job index из queued в running."""

    def load_chunk(self, chunk_id: str) -> StoredChunk | None:
        """Строка doc_chunk по id."""

    def load_active(self, embedding_source: str) -> tuple[StoredChunk, ...]:
        """Активные чанки источника."""

    def count_active(self, embedding_source: str) -> int:
        """Число активных чанков источника."""

    def service_context(self, service_id: str) -> ServiceContext:
        """Имя, организация и алиасы сервиса."""

    def complete_index(
        self,
        job_id: str,
        *,
        upserted: int,
        deleted: int,
        message_id: str,
        trace_id: str,
    ) -> None:
        """Ставит job succeeded, SSE и ключ inbox."""

    def fail_index(
        self,
        job_id: str,
        error: AnalyzerError,
        *,
        attempt: int,
        max_attempts: int,
    ) -> None:
        """Пишет failed или queued по классу ошибки."""


@dataclass(frozen=True)
class IndexOutcome:
    """Итог пачки. collection - физическое имя, куда писали."""

    status: str
    error_code: str | None
    upserted: int
    deleted: int
    collection: str


def write_embedding_point(
    client: LlmClient,
    text: str,
    point_id: str,
    sink: PointSink,
) -> None:
    """Считает вектор и пишет точку. Ошибка размерности точку не создает."""

    vector = client.embed(text)
    sink.upsert(point_id, vector)


def index_message_id(message: IndexMessage) -> str:
    """SHA-256 канонического JSON IndexJob. Ключ consumer_inbox."""

    payload = json.dumps(
        message.document(), ensure_ascii=False, sort_keys=True, separators=(",", ":")
    )
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def stable_collection(source: str) -> str:
    """Физическая коллекция источника без суффикса сборки."""

    return f"docs_{source}_1024"


def execute_index(
    message: IndexMessage,
    client: LlmClient,
    store: IndexStore,
    vectors: VectorIndex,
    *,
    alias: str,
    clock: Callable[[], datetime] | None = None,
) -> IndexOutcome:
    """Пишет точки сообщения. full_rebuild сверяет алиас и count."""

    digest = index_message_id(message)
    if message.job_id != "" and store.inbox_seen(digest):
        return IndexOutcome("succeeded", None, 0, 0, "")
    if message.job_id != "":
        store.mark_index_running(message.job_id)
    try:
        if message.full_rebuild:
            outcome = _rebuild(message, client, store, vectors, alias=alias, clock=clock)
        else:
            outcome = _partial(message, client, store, vectors, alias=alias)
    except AnalyzerError as exc:
        if message.job_id != "":
            _remember_failure(store, message, exc, client.settings.job_max_attempts)
        raise
    if message.job_id != "":
        store.complete_index(
            message.job_id,
            upserted=outcome.upserted,
            deleted=outcome.deleted,
            message_id=digest,
            trace_id=message.trace_id,
        )
    get_logger().info(
        "Точки Qdrant записаны",
        event_type="qdrant_upsert",
        job_id=message.job_id,
        service_id=message.service_id,
        trace_id=message.trace_id,
        upserted=outcome.upserted,
        deleted=outcome.deleted,
        embedding_source=message.embedding_source,
        collection=outcome.collection,
    )
    return outcome


class QdrantHttp:
    """HTTP-клиент Qdrant. Ключ уходит в заголовок и в лог не пишется."""

    def __init__(
        self,
        base_url: str,
        api_key: str = "",
        *,
        transport: httpx.BaseTransport | None = None,
        timeout: float = 30,
    ) -> None:
        self._base = base_url.rstrip("/")
        self._api_key = api_key
        self._transport = transport
        self._timeout = timeout

    def alias_target(self, alias: str) -> str | None:
        body = self._json("GET", "/aliases")
        aliases = body.get("aliases") if isinstance(body, Mapping) else None
        if not isinstance(aliases, list):
            raise AnalyzerError("UNHANDLED", "Qdrant недоступен")
        for item in aliases:
            if isinstance(item, Mapping) and item.get("alias_name") == alias:
                name = item.get("collection_name")
                if isinstance(name, str):
                    return name
        return None

    def create_collection(self, name: str) -> None:
        _check_name(name)
        if self._status("GET", f"/collections/{name}") == 200:
            return
        self._ok(
            "PUT",
            f"/collections/{name}",
            {
                "vectors": {"dense": {"size": 1024, "distance": "Cosine"}},
                "sparse_vectors": {"sparse": {}},
            },
        )
        try:
            for field in _KEYWORD_FIELDS:
                self._ok(
                    "PUT",
                    f"/collections/{name}/index",
                    {"field_name": field, "field_schema": "keyword"},
                )
        except AnalyzerError:
            self.delete_collection(name)
            raise

    def delete_collection(self, name: str) -> None:
        _check_name(name)
        status = self._status("DELETE", f"/collections/{name}")
        if status in {200, 404}:
            return
        raise AnalyzerError("UNHANDLED", "Qdrant недоступен")

    def switch_alias(self, alias: str, collection: str) -> None:
        _check_name(alias)
        _check_name(collection)
        actions: list[dict[str, Any]] = []
        if self.alias_target(alias) is not None:
            actions.append({"delete_alias": {"alias_name": alias}})
        actions.append({"create_alias": {"collection_name": collection, "alias_name": alias}})
        self._ok("POST", "/collections/aliases", {"actions": actions})

    def fetch_payload(self, collection: str, point_id: str) -> Mapping[str, Any] | None:
        _check_name(collection)
        status, body = self._call("GET", f"/collections/{collection}/points/{point_id}", None)
        if status == 404:
            return None
        if status != 200 or not isinstance(body, Mapping):
            raise AnalyzerError("UNHANDLED", "Qdrant недоступен")
        payload = body.get("payload")
        if not isinstance(payload, Mapping):
            return None
        return payload

    def upsert_point(
        self,
        collection: str,
        point_id: str,
        dense: Sequence[float],
        sparse_indices: Sequence[int],
        sparse_values: Sequence[float],
        payload: Mapping[str, Any],
    ) -> None:
        _check_name(collection)
        self._ok(
            "PUT",
            f"/collections/{collection}/points?wait=true",
            {
                "points": [
                    {
                        "id": point_id,
                        "vector": {
                            "dense": [float(value) for value in dense],
                            "sparse": {
                                "indices": [int(value) for value in sparse_indices],
                                "values": [float(value) for value in sparse_values],
                            },
                        },
                        "payload": dict(payload),
                    }
                ]
            },
        )

    def delete_points(self, collection: str, ids: Sequence[str]) -> None:
        if not ids:
            return
        _check_name(collection)
        self._ok(
            "POST",
            f"/collections/{collection}/points/delete?wait=true",
            {"points": list(ids)},
        )

    def count_points(self, collection: str) -> int:
        _check_name(collection)
        body = self._json("POST", f"/collections/{collection}/points/count", {"exact": True})
        raw = body.get("count") if isinstance(body, Mapping) else None
        if isinstance(raw, bool) or not isinstance(raw, int):
            raise AnalyzerError("UNHANDLED", "Qdrant недоступен")
        return raw

    def _json(self, method: str, path: str, payload: Mapping[str, Any] | None = None) -> Any:
        status, body = self._call(method, path, payload)
        if status != 200:
            raise AnalyzerError("UNHANDLED", "Qdrant недоступен")
        return body

    def _ok(self, method: str, path: str, payload: Mapping[str, Any] | None) -> None:
        status, _body = self._call(method, path, payload)
        if status != 200:
            raise AnalyzerError("UNHANDLED", "Qdrant недоступен")

    def _status(self, method: str, path: str) -> int:
        status, _body = self._call(method, path, None)
        return status

    def _call(
        self,
        method: str,
        path: str,
        payload: Mapping[str, Any] | None,
    ) -> tuple[int, Any]:
        headers = {"api-key": self._api_key} if self._api_key else {}
        try:
            with httpx.Client(
                base_url=self._base,
                transport=self._transport,
                timeout=self._timeout,
                headers=headers,
            ) as client:
                response = client.request(
                    method, path, json=None if payload is None else dict(payload)
                )
        except httpx.HTTPError:
            get_logger().error(
                "Qdrant недоступен",
                event_type="qdrant_unavailable",
                code="UNHANDLED",
            )
            raise AnalyzerError("UNHANDLED", "Qdrant недоступен") from None
        if response.status_code >= 400 and response.status_code != 404:
            get_logger().error(
                "Qdrant недоступен",
                event_type="qdrant_unavailable",
                code="UNHANDLED",
                http_status=response.status_code,
            )
        try:
            loaded: Any = response.json()
        except ValueError:
            loaded = None
        result = loaded.get("result") if isinstance(loaded, Mapping) else loaded
        return response.status_code, result


def _partial(
    message: IndexMessage,
    client: LlmClient,
    store: IndexStore,
    vectors: VectorIndex,
    *,
    alias: str,
) -> IndexOutcome:
    _same_source(message, client)
    target = vectors.alias_target(alias)
    if target is None:
        target = stable_collection(message.embedding_source)
        vectors.create_collection(target)
        vectors.switch_alias(alias, target)
    elif _source_of(target) != message.embedding_source:
        get_logger().error(
            "Источник эмбеддинга не совпал с коллекцией",
            event_type="index_source_mismatch",
            code="EMBEDDING_SOURCE_MISMATCH",
            job_id=message.job_id,
            service_id=message.service_id,
            trace_id=message.trace_id,
            collection=target,
        )
        raise EmbeddingSourceMismatch()
    upserted = 0
    contexts: dict[str, ServiceContext] = {}
    for chunk_id, digest in message.upserts:
        chunk = store.load_chunk(chunk_id)
        if chunk is None or not chunk.active or chunk.embedding_source != message.embedding_source:
            continue
        current = vectors.fetch_payload(target, chunk_id)
        if current is not None and current.get("content_hash") == digest:
            continue
        dense = client.embed(chunk.text)
        sparse = deterministic_sparse(chunk.text)
        vectors.upsert_point(
            target,
            chunk.chunk_id,
            dense,
            sparse.indices,
            sparse.values,
            _payload(chunk, _context(store, contexts, chunk.service_id)),
        )
        upserted += 1
    if message.deletes:
        vectors.delete_points(target, message.deletes)
    return IndexOutcome("succeeded", None, upserted, len(message.deletes), target)


def _rebuild(
    message: IndexMessage,
    client: LlmClient,
    store: IndexStore,
    vectors: VectorIndex,
    *,
    alias: str,
    clock: Callable[[], datetime] | None,
) -> IndexOutcome:
    _same_source(message, client)
    original = vectors.alias_target(alias)
    name = f"{stable_collection(message.embedding_source)}_build_{_stamp(clock)}"
    vectors.create_collection(name)
    try:
        chunks = store.load_active(message.embedding_source)
        contexts: dict[str, ServiceContext] = {}
        for chunk in chunks:
            dense = client.embed(chunk.text)
            sparse = deterministic_sparse(chunk.text)
            vectors.upsert_point(
                name,
                chunk.chunk_id,
                dense,
                sparse.indices,
                sparse.values,
                _payload(chunk, _context(store, contexts, chunk.service_id)),
            )
        _guard_alias(vectors, alias, original, name, message)
        counted = vectors.count_points(name)
        expected = store.count_active(message.embedding_source)
        if counted != expected:
            vectors.delete_collection(name)
            get_logger().error(
                "Число точек не совпало с числом чанков",
                event_type="index_count_mismatch",
                code="INDEX_COUNT_MISMATCH",
                job_id=message.job_id,
                service_id=message.service_id,
                trace_id=message.trace_id,
                collection=name,
                counted=counted,
                expected=expected,
            )
            raise IndexCountMismatch()
        _guard_alias(vectors, alias, original, name, message)
        vectors.switch_alias(alias, name)
        if original and original != name:
            try:
                vectors.delete_collection(original)
            except AnalyzerError:
                get_logger().warning(
                    "Старая коллекция не удалена",
                    event_type="qdrant_old_collection",
                    collection=original,
                    job_id=message.job_id,
                )
        return IndexOutcome("succeeded", None, len(chunks), 0, name)
    except AnalyzerError:
        _drop_unswitched(vectors, alias, name)
        raise


def _guard_alias(
    vectors: VectorIndex,
    alias: str,
    original: str | None,
    name: str,
    message: IndexMessage,
) -> None:
    current = vectors.alias_target(alias)
    if current == original:
        return
    if current != name:
        vectors.delete_collection(name)
    get_logger().error(
        "Алиас коллекции сменился",
        event_type="index_alias_moved",
        code="INDEX_ALIAS_MOVED",
        job_id=message.job_id,
        service_id=message.service_id,
        trace_id=message.trace_id,
        collection=name,
    )
    raise IndexAliasMoved()


def _drop_unswitched(vectors: VectorIndex, alias: str, name: str) -> None:
    try:
        if vectors.alias_target(alias) == name:
            return
        vectors.delete_collection(name)
    except AnalyzerError:
        return


def _same_source(message: IndexMessage, client: LlmClient) -> None:
    expected = embedding_source_name(
        client.settings.llm_provider,
        client.settings.bridge_embedding_mode,
    )
    if message.embedding_source != expected:
        raise EmbeddingSourceMismatch()


def _source_of(name: str) -> str | None:
    if name.startswith("docs_bge_m3_1024"):
        return "bge_m3"
    if name.startswith("docs_det_v1_1024"):
        return "det_v1"
    return None


def _context(
    store: IndexStore,
    cache: dict[str, ServiceContext],
    service_id: str,
) -> ServiceContext:
    found = cache.get(service_id)
    if found is None:
        found = store.service_context(service_id)
        cache[service_id] = found
    return found


def _payload(chunk: StoredChunk, ctx: ServiceContext) -> dict[str, Any]:
    title = chunk.title or chunk.path or chunk.section_slug
    return {
        "org_id": ctx.org_id,
        "tenant_id": ctx.tenant_id,
        "service_id": chunk.service_id,
        "kind": chunk.kind,
        "section_id": chunk.section_id or "",
        "section_slug": chunk.section_slug,
        "title": title,
        "path": chunk.path,
        "start_line": chunk.start_line,
        "end_line": chunk.end_line,
        "commit_sha": chunk.commit_sha or "",
        "content_hash": chunk.content_hash,
        "embedding_source": chunk.embedding_source,
        "service_name": ctx.service_name,
        "aliases": list(ctx.aliases),
        "language": "markdown"
        if chunk.kind == "doc"
        else _CODE_LANGUAGE.get(Path(chunk.path).suffix.lower(), ""),
        "text": chunk.text,
    }


def _stamp(clock: Callable[[], datetime] | None) -> str:
    moment = datetime.now(UTC) if clock is None else clock()
    if moment.tzinfo is None:
        raise ValueError("Часы индексации должны быть с временной зоной")
    return moment.astimezone(UTC).strftime("%Y%m%d%H%M%S")


def _check_name(name: str) -> None:
    if _NAME.fullmatch(name) is None:
        raise AnalyzerError("UNHANDLED", "Qdrant недоступен")


def _remember_failure(
    store: IndexStore, message: IndexMessage, error: AnalyzerError, max_attempts: int
) -> None:
    try:
        store.fail_index(message.job_id, error, attempt=message.attempt, max_attempts=max_attempts)
    except Exception:
        get_logger().error(
            "Статус индексации не записан",
            event_type="index_status_failed",
            code=error.code,
            job_id=message.job_id,
            trace_id=message.trace_id,
        )
