"""Клиент Qdrant и правила upsert, удаления и full_rebuild."""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from typing import Any

import httpx
import pytest

from daas_analyzer.config import load_settings
from daas_analyzer.domain.errors import (
    AnalyzerError,
    EmbeddingSourceMismatch,
    IndexAliasMoved,
    IndexCountMismatch,
)
from daas_analyzer.domain.models import IndexMessage, ServiceContext, StoredChunk
from daas_analyzer.indexing.qdrant import (
    QdrantHttp,
    execute_index,
    index_message_id,
    stable_collection,
)
from daas_analyzer.llm.client import LlmClient
from daas_analyzer.log import configure_logging

SECRET = "qdrant-secret"
SERVICE = "22222222-2222-4222-8222-222222222222"
TENANT = "33333333-3333-4333-8333-333333333333"
ORG = "44444444-4444-4444-8444-444444444444"
JOB = "55555555-5555-4555-8555-555555555555"
CHUNK = "66666666-6666-4666-8666-666666666666"
TRACE = "trace-index"
ALIAS = "docs_active"


@pytest.fixture(autouse=True)
def _bind_logs() -> None:
    configure_logging("info")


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


class MemoryVectors:
    def __init__(self) -> None:
        self.alias: str | None = "docs_det_v1_1024"
        self.reads = 0
        self.move_after: int | None = None
        self.collections: dict[str, dict[str, dict[str, Any]]] = {}
        self.created: list[str] = []
        self.deleted: list[str] = []
        self.switched: list[str] = []
        self.count_override: int | None = None
        self.embeds_seen: list[int] = []

    def alias_target(self, alias: str) -> str | None:
        del alias
        self.reads += 1
        if self.move_after is not None and self.reads >= self.move_after:
            return "docs_moved_1024"
        return self.alias

    def create_collection(self, name: str) -> None:
        self.created.append(name)
        self.collections.setdefault(name, {})

    def delete_collection(self, name: str) -> None:
        self.deleted.append(name)
        self.collections.pop(name, None)

    def switch_alias(self, alias: str, collection: str) -> None:
        del alias
        self.switched.append(collection)
        self.alias = collection

    def fetch_payload(self, collection: str, point_id: str) -> Mapping[str, Any] | None:
        found = self.collections.get(collection, {}).get(point_id)
        if found is None:
            return None
        return found

    def upsert_point(
        self,
        collection: str,
        point_id: str,
        dense: Sequence[float],
        sparse_indices: Sequence[int],
        sparse_values: Sequence[float],
        payload: Mapping[str, Any],
    ) -> None:
        self.collections.setdefault(collection, {})[point_id] = dict(payload)
        self.embeds_seen.append(len(dense))
        assert len(sparse_indices) == len(sparse_values)

    def delete_points(self, collection: str, ids: Sequence[str]) -> None:
        bucket = self.collections.setdefault(collection, {})
        for point_id in ids:
            bucket.pop(point_id, None)

    def count_points(self, collection: str) -> int:
        if self.count_override is not None:
            return self.count_override
        return len(self.collections.get(collection, {}))


class MemoryStore:
    def __init__(self, chunk: StoredChunk | None) -> None:
        self.chunk = chunk
        self.seen = False
        self.running = ""
        self.completed: tuple[int, int] | None = None
        self.failed: str | None = None

    def inbox_seen(self, message_id: str) -> bool:
        del message_id
        return self.seen

    def mark_index_running(self, job_id: str) -> None:
        self.running = job_id

    def load_chunk(self, chunk_id: str) -> StoredChunk | None:
        if self.chunk is not None and self.chunk.chunk_id == chunk_id:
            return self.chunk
        return None

    def load_active(self, embedding_source: str) -> tuple[StoredChunk, ...]:
        if (
            self.chunk is not None
            and self.chunk.active
            and self.chunk.embedding_source == embedding_source
        ):
            return (self.chunk,)
        return ()

    def count_active(self, embedding_source: str) -> int:
        return len(self.load_active(embedding_source))

    def service_context(self, service_id: str) -> ServiceContext:
        return ServiceContext(service_id, "checkout", TENANT, ORG, ("pay",))

    def complete_index(
        self,
        job_id: str,
        *,
        upserted: int,
        deleted: int,
        message_id: str,
        trace_id: str,
    ) -> None:
        del job_id, message_id, trace_id
        self.completed = (upserted, deleted)
        self.seen = True

    def fail_index(
        self,
        job_id: str,
        error: Exception,
        *,
        attempt: int,
        max_attempts: int,
    ) -> None:
        del job_id, attempt, max_attempts
        code = getattr(error, "code", "")
        self.failed = str(code)


def test_ac_analyzer_032_alias_move_drops_build_collection() -> None:
    vectors = MemoryVectors()
    vectors.move_after = 2
    store = MemoryStore(_chunk())
    with pytest.raises(IndexAliasMoved):
        execute_index(
            _message(full_rebuild=True),
            _client(),
            store,
            vectors,
            alias=ALIAS,
            clock=lambda: datetime(2026, 12, 17, 8, 0, tzinfo=UTC),
        )
    build = "docs_det_v1_1024_build_20261217080000"
    assert build in vectors.created
    assert build in vectors.deleted
    assert vectors.switched == []
    assert build not in vectors.collections
    assert store.failed == "INDEX_ALIAS_MOVED"
    assert store.running == JOB


def test_full_rebuild_switches_alias_after_matching_count() -> None:
    vectors = MemoryVectors()
    previous = vectors.alias
    store = MemoryStore(_chunk())
    outcome = execute_index(
        _message(full_rebuild=True),
        _client(),
        store,
        vectors,
        alias=ALIAS,
        clock=lambda: datetime(2026, 12, 17, 8, 0, tzinfo=UTC),
    )
    assert outcome.status == "succeeded"
    assert outcome.upserted == 1
    assert outcome.collection == "docs_det_v1_1024_build_20261217080000"
    assert vectors.switched == [outcome.collection]
    assert previous in vectors.deleted
    assert store.completed == (1, 0)
    assert CHUNK in vectors.collections[outcome.collection]


def test_count_mismatch_keeps_alias_and_deletes_build() -> None:
    vectors = MemoryVectors()
    vectors.count_override = 0
    store = MemoryStore(_chunk())
    with pytest.raises(IndexCountMismatch):
        execute_index(
            _message(full_rebuild=True),
            _client(),
            store,
            vectors,
            alias=ALIAS,
            clock=lambda: datetime(2026, 12, 17, 8, 0, tzinfo=UTC),
        )
    assert vectors.switched == []
    assert "docs_det_v1_1024_build_20261217080000" in vectors.deleted
    assert store.failed == "INDEX_COUNT_MISMATCH"


def test_partial_upsert_skips_same_hash_and_deletes_only_listed() -> None:
    vectors = MemoryVectors()
    vectors.alias = None
    chunk = _chunk()
    store = MemoryStore(chunk)
    client = _client()
    first = execute_index(_message(), client, store, vectors, alias=ALIAS)
    assert first.upserted == 1
    assert first.collection == stable_collection("det_v1")
    point = vectors.collections[first.collection][CHUNK]
    assert point["text"] == "текст чанка"
    assert point["org_id"] == ORG
    assert point["aliases"] == ["pay"]
    assert point["language"] == "markdown"
    assert point["embedding_source"] == "det_v1"
    assert len(vectors.embeds_seen) == 1
    vectors.collections[first.collection]["other"] = {"content_hash": "stay"}
    again = execute_index(
        _message(trace="trace-again", deletes=(CHUNK,)),
        client,
        MemoryStore(chunk),
        vectors,
        alias=ALIAS,
    )
    assert again.upserted == 0
    assert len(vectors.embeds_seen) == 1
    assert CHUNK not in vectors.collections[first.collection]
    assert vectors.collections[first.collection]["other"]["content_hash"] == "stay"


def test_same_message_is_not_applied_twice() -> None:
    vectors = MemoryVectors()
    vectors.alias = None
    store = MemoryStore(_chunk())
    message = _message()
    execute_index(message, _client(), store, vectors, alias=ALIAS)
    second = execute_index(message, _client(), store, vectors, alias=ALIAS)
    assert second.upserted == 0
    assert len(vectors.embeds_seen) == 1
    assert index_message_id(message) == index_message_id(message)


def test_source_mismatch_does_not_write_points() -> None:
    vectors = MemoryVectors()
    store = MemoryStore(_chunk())
    with pytest.raises(EmbeddingSourceMismatch):
        execute_index(_message(source="bge_m3"), _client(), store, vectors, alias=ALIAS)
    assert vectors.created == []
    assert vectors.collections == {}
    assert store.failed == "EMBEDDING_SOURCE_MISMATCH"
    vectors.alias = "docs_det_v1_1024"
    store.failed = None
    with pytest.raises(EmbeddingSourceMismatch):
        execute_index(
            _message(source="bge_m3"),
            _client(provider="real"),
            store,
            vectors,
            alias=ALIAS,
        )
    assert vectors.created == []
    assert CHUNK not in vectors.collections.get("docs_det_v1_1024", {})


def test_http_client_creates_collection_and_upserts_without_logging_secret(
    capsys: pytest.CaptureFixture[str],
) -> None:
    fields = (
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
    script = Script(
        [
            _status(404),
            _ok(True),
            *[_ok(True) for _field in fields],
        ]
    )
    client = QdrantHttp("http://qdrant:6333", SECRET, transport=httpx.MockTransport(script))
    client.create_collection("docs_det_v1_1024")
    created = json.loads(script.requests[1].content)
    assert created["vectors"]["dense"] == {"size": 1024, "distance": "Cosine"}
    assert "sparse" in created["sparse_vectors"]
    indexed = {json.loads(request.content)["field_name"] for request in script.requests[2:]}
    assert indexed == set(fields)
    assert all(request.headers["api-key"] == SECRET for request in script.requests)

    upsert_script = Script([_ok(True)])
    writer = QdrantHttp("http://qdrant:6333", SECRET, transport=httpx.MockTransport(upsert_script))
    writer.upsert_point(
        "docs_det_v1_1024",
        CHUNK,
        [0.25],
        [3],
        [1.5],
        {"text": "секретныйтекст", "content_hash": "abc"},
    )
    body = json.loads(upsert_script.requests[0].content)
    assert "wait=true" in str(upsert_script.requests[0].url)
    assert body["points"][0]["vector"]["dense"] == [0.25]
    assert body["points"][0]["vector"]["sparse"] == {"indices": [3], "values": [1.5]}
    assert upsert_script.requests[0].headers["api-key"] == SECRET
    captured = capsys.readouterr().out
    assert SECRET not in captured
    assert "секретныйтекст" not in captured


def test_http_errors_hide_secret_and_missing_point_is_empty(
    capsys: pytest.CaptureFixture[str],
) -> None:
    missing = QdrantHttp(
        "http://qdrant:6333",
        SECRET,
        transport=httpx.MockTransport(Script([_status(404)])),
    )
    assert missing.fetch_payload("docs_det_v1_1024", CHUNK) is None
    gone = QdrantHttp(
        "http://qdrant:6333",
        SECRET,
        transport=httpx.MockTransport(Script([_status(404)])),
    )
    gone.delete_collection("docs_det_v1_1024")
    aliases = QdrantHttp(
        "http://qdrant:6333",
        SECRET,
        transport=httpx.MockTransport(
            Script(
                [
                    _ok(
                        {
                            "aliases": [
                                {
                                    "alias_name": ALIAS,
                                    "collection_name": "docs_det_v1_1024",
                                }
                            ]
                        }
                    )
                ]
            )
        ),
    )
    assert aliases.alias_target(ALIAS) == "docs_det_v1_1024"
    counted = QdrantHttp(
        "http://qdrant:6333",
        SECRET,
        transport=httpx.MockTransport(Script([_ok({"count": 4})])),
    )
    assert counted.count_points("docs_det_v1_1024") == 4
    broken = QdrantHttp(
        "http://qdrant:6333",
        SECRET,
        transport=httpx.MockTransport(
            Script([httpx.ConnectError(SECRET), _status(500, {"error": SECRET})])
        ),
    )
    with pytest.raises(AnalyzerError) as first:
        broken.alias_target(ALIAS)
    with pytest.raises(AnalyzerError) as second:
        broken.alias_target(ALIAS)
    assert SECRET not in str(first.value)
    assert SECRET not in str(second.value)
    assert SECRET not in capsys.readouterr().out
    rejected = QdrantHttp("http://qdrant:6333", transport=httpx.MockTransport(Script([])))
    with pytest.raises(AnalyzerError):
        rejected.delete_collection("../secret")


def test_switch_alias_replaces_previous_target() -> None:
    script = Script(
        [
            _ok({"aliases": [{"alias_name": ALIAS, "collection_name": "docs_det_v1_1024"}]}),
            _ok(True),
        ]
    )
    client = QdrantHttp("http://qdrant:6333", transport=httpx.MockTransport(script))
    client.switch_alias(ALIAS, "docs_det_v1_1024_build_20261217080000")
    body = json.loads(script.requests[1].content)
    assert body["actions"][0] == {"delete_alias": {"alias_name": ALIAS}}
    assert body["actions"][1]["create_alias"]["collection_name"].endswith("20261217080000")


def _chunk() -> StoredChunk:
    return StoredChunk(
        chunk_id=CHUNK,
        service_id=SERVICE,
        kind="doc",
        section_id="11111111-1111-4111-8111-111111111111",
        ordinal=0,
        path="",
        start_line=None,
        end_line=None,
        stable_key="11111111-1111-4111-8111-111111111111:0",
        text="текст чанка",
        content_hash="a" * 64,
        commit_sha="c" * 40,
        embedding_source="det_v1",
        active=True,
        section_slug="overview",
        title="Обзор",
    )


def _message(
    *,
    full_rebuild: bool = False,
    source: str = "det_v1",
    trace: str = TRACE,
    deletes: tuple[str, ...] = (),
) -> IndexMessage:
    return IndexMessage(
        job_id=JOB,
        service_id=SERVICE,
        attempt=1,
        embedding_source=source,
        full_rebuild=full_rebuild,
        upserts=() if full_rebuild else ((CHUNK, "a" * 64),),
        deletes=deletes,
        trace_id=trace,
    )


def _client(provider: str = "mock") -> LlmClient:
    env = {
        "DAAS_ANALYZER_DATABASE_URL": (
            "postgres://daas_analyzer:change-me@postgres:5432/daas?sslmode=disable"
        ),
        "DAAS_RABBITMQ_URL": "amqp://daas:change-me@rabbitmq:5672/",
        "DAAS_LLM_PROVIDER": provider,
        "DAAS_LLM_MAX_RETRIES": "0",
    }
    if provider == "real":
        env["DAAS_LLM_API_KEY"] = "llm-secret"
        env["DAAS_LLM_RPM"] = "10"
    return LlmClient(
        load_settings(env),
        transport=httpx.MockTransport(Script([])),
        rng=lambda: 0.0,
        sleep=lambda _seconds: None,
    )


def _ok(result: object) -> httpx.Response:
    return httpx.Response(200, json={"result": result, "status": "ok"})


def _status(code: int, result: object | None = None) -> httpx.Response:
    return httpx.Response(code, json={"result": result, "status": "error"})
