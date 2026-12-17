"""AC-ANALYZER-017, 018, 048, 050, 051: потребитель очереди init."""

from __future__ import annotations

import ast
import json
import os
import shutil
import threading
import time
from collections.abc import Callable, Mapping
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import httpx
import pika
import pytest
from test_git_prepare import (
    ROOT,
    base_url,
    core_token,
    fixture_server,
    write_recording_git,
)

from daas_analyzer.config import Settings, load_settings
from daas_analyzer.db.repo import DatabaseUnreachable
from daas_analyzer.domain.errors import (
    AnalyzerError,
    EmbeddingDimMismatch,
    FailureOutcome,
    GitAuth,
    GitClone,
)
from daas_analyzer.domain.models import JobClaim, OutboxInsert, ServiceGitTarget
from daas_analyzer.domain.outcome import (
    plan_claim,
    plan_failure,
    started_record,
    waiting_record,
)
from daas_analyzer.llm.client import ChatMessage, LlmClient
from daas_analyzer.log import configure_logging
from daas_analyzer.mq.consumer import InitConsumer, _AmqpDelivery, bind_init_queue, connect_rabbit
from daas_analyzer.mq.messages import InitMessage, parse_init_message
from daas_analyzer.pipelines.init import run_init_job

JOB = "00000000-0000-4000-8000-000000000101"
SERVICE = "00000000-0000-4000-8000-000000000102"
TENANT = "00000000-0000-4000-8000-000000000103"
TRACE = "trace-init-1"
DEPLOY = "deploy-secret-value"
NOW = datetime(2026, 12, 17, 12, 0, tzinfo=UTC)
SCHEMA: dict[str, Any] = {"type": "object"}
ACTIVE = frozenset({"running", "waiting_llm"})


class Delivery:
    def __init__(self, body: bytes) -> None:
        self.body = body
        self.acked = False

    def ack(self) -> None:
        self.acked = True


class MemoryJob:
    def __init__(self, *, status: str = "queued", attempt: int = 1) -> None:
        self.status = status
        self.attempt = attempt
        self.heartbeat_at: datetime | None = None
        self.started_at: datetime | None = None
        self.finished_at: datetime | None = None
        self.error_code: str | None = None
        self.error_message: str | None = None
        self.heartbeat_writes = 0


class MemoryStore:
    """Память с теми же правилами, что и репозиторий. Брокера нет."""

    def __init__(self, job: MemoryJob | None = None) -> None:
        self.job = job if job is not None else MemoryJob()
        self.steps: dict[tuple[str, str], str] = {}
        self.outbox: list[OutboxInsert] = []
        self.service: ServiceGitTarget | None = ServiceGitTarget(
            repo_url="https://github.com/example/archived-demo",
            repo_path="",
            target_branch="",
            target_branch_source="default",
        )
        self._lock = threading.Lock()
        self.fail_begin: Exception | None = None
        self.fail_heartbeat: Exception | None = None
        self.on_load: Callable[[], None] | None = None
        self.absent = False

    def begin(
        self,
        job_id: str,
        now: datetime,
        *,
        service_id: str,
        tenant_id: str,
        kind: str,
    ) -> JobClaim:
        del job_id, service_id, tenant_id
        if self.fail_begin is not None:
            raise self.fail_begin
        if self.absent:
            return JobClaim(status="missing", attempt=1, run=False, ack=False)
        with self._lock:
            claim = plan_claim(self.job.status, self.job.attempt)
            if self.job.status == "queued":
                self.job.status = "running"
                self.job.heartbeat_at = now
                self.job.started_at = now
                self.job.heartbeat_writes += 1
                self.outbox.append(
                    started_record(
                        job_id=JOB,
                        service_id=SERVICE,
                        tenant_id=TENANT,
                        kind=kind,
                    )
                )
            elif self.job.status in ACTIVE:
                self.job.heartbeat_at = now
                self.job.heartbeat_writes += 1
            return claim

    def job_status(self, job_id: str) -> str:
        del job_id
        with self._lock:
            return self.job.status

    def write_heartbeat(self, job_id: str, now: datetime) -> bool:
        del job_id
        if self.fail_heartbeat is not None:
            raise self.fail_heartbeat
        with self._lock:
            if self.job.status not in ACTIVE:
                return False
            self.job.heartbeat_at = now
            self.job.heartbeat_writes += 1
            return True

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
        del service_id, kind
        with self._lock:
            if self.job.status not in ACTIVE:
                return False
            if self.steps.get((job_id, step_code)) == "succeeded":
                return False
            self.steps[(job_id, step_code)] = "running"
            self.job.status = "waiting_llm"
            self.job.heartbeat_at = now
            self.job.heartbeat_writes += 1
            self.outbox.append(
                waiting_record(
                    job_id=job_id,
                    service_id=SERVICE,
                    tenant_id=tenant_id,
                    step_code=step_code,
                )
            )
            return True

    def step_status(self, job_id: str, step_code: str) -> str | None:
        with self._lock:
            return self.steps.get((job_id, step_code))

    def resume_if_waiting(self, job_id: str, now: datetime) -> bool:
        del job_id
        with self._lock:
            if self.job.status != "waiting_llm":
                return False
            self.job.status = "running"
            self.job.heartbeat_at = now
            return True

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
        del job_id
        with self._lock:
            plan = plan_failure(
                status=self.job.status,
                attempt=self.job.attempt,
                error=error,
                max_attempts=max_attempts,
                routing_key=routing_key,
                job_id=JOB,
                service_id=service_id,
                tenant_id=tenant_id,
                kind=kind,
                payload=payload,
            )
            if plan is None:
                return None
            self.job.status = plan.outcome.status
            self.job.attempt = plan.outcome.attempt
            self.job.error_code = plan.outcome.error_code
            self.job.error_message = error.message
            self.job.finished_at = now if plan.outcome.status == "failed" else None
            self.outbox.extend(plan.records)
            return plan.outcome

    def load_service(self, service_id: str) -> ServiceGitTarget | None:
        del service_id
        if self.on_load is not None:
            self.on_load()
        return self.service


def settings_for(**extra: str) -> Settings:
    env = {
        "DAAS_ANALYZER_DATABASE_URL": (
            "postgres://daas_analyzer:change-me@postgres:5432/daas?sslmode=disable"
        ),
        "DAAS_RABBITMQ_URL": "amqp://daas:change-me@rabbitmq:5672/",
        "DAAS_LLM_PROVIDER": "mock",
        "DAAS_GIT_HTTP_TIMEOUT_SEC": "60",
    }
    env.update(extra)
    return load_settings(env)


def message_body(attempt: int = 1) -> bytes:
    return json.dumps(
        {
            "job_id": JOB,
            "service_id": SERVICE,
            "tenant_id": TENANT,
            "kind": "init",
            "attempt": attempt,
            "trace_id": TRACE,
        }
    ).encode()


def broker_rows(store: MemoryStore) -> list[OutboxInsert]:
    return [row for row in store.outbox if row.routing_key is not None]


def sse_rows(store: MemoryStore, event: str) -> list[OutboxInsert]:
    return [row for row in store.outbox if row.sse_event == event]


def consumer_for(
    store: MemoryStore,
    work: Callable[[InitMessage, Any], None],
    *,
    settings: Settings | None = None,
    llm: LlmClient | None = None,
    clock: Callable[[], datetime] | None = None,
) -> InitConsumer:
    return InitConsumer(
        store,
        settings if settings is not None else settings_for(),
        work,
        llm=llm,
        clock=clock or (lambda: NOW),
        heartbeat_sec=15,
    )


@pytest.fixture(autouse=True)
def _logs() -> None:
    configure_logging("info")


def test_parse_init_rejects_extra_field_and_bool_attempt() -> None:
    parsed = parse_init_message(message_body())
    assert parsed.kind == "init"
    assert parsed.attempt == 1
    with pytest.raises(ValueError):
        parse_init_message(b"{}")
    payload = json.loads(message_body())
    payload["token"] = DEPLOY
    with pytest.raises(ValueError):
        parse_init_message(json.dumps(payload).encode())
    payload = json.loads(message_body())
    payload["attempt"] = True
    with pytest.raises(ValueError):
        parse_init_message(json.dumps(payload).encode())


def test_invalid_message_is_not_acked(capsys: pytest.CaptureFixture[str]) -> None:
    store = MemoryStore()
    consumer = consumer_for(store, lambda _message, _session: None)
    delivery = Delivery(b"not-json")
    consumer.handle(delivery)
    consumer.stop()
    assert delivery.acked is False
    assert store.job.status == "queued"
    assert DEPLOY not in capsys.readouterr().out


def test_cancelled_at_start_is_acked_without_heartbeat_or_outbox() -> None:
    store = MemoryStore(MemoryJob(status="cancelled"))
    called = False

    def work(_message: InitMessage, _session: Any) -> None:
        nonlocal called
        called = True

    delivery = Delivery(message_body())
    consumer_for(store, work).handle(delivery)
    assert delivery.acked is True
    assert called is False
    assert store.job.status == "cancelled"
    assert store.job.heartbeat_at is None
    assert store.outbox == []
    assert store.job.attempt == 1


def test_ac_analyzer_017_bridge_waiting_llm_is_acked_before_step_succeeds() -> None:
    store = MemoryStore()
    seen: dict[str, object] = {}
    delivery = Delivery(message_body())

    def transport(request: httpx.Request) -> httpx.Response:
        del request
        seen["acked"] = delivery.acked
        seen["status"] = store.job_status(JOB)
        seen["step"] = store.step_status(JOB, "project_map")
        seen["heartbeat"] = store.job.heartbeat_at
        waiting = sse_rows(store, "job.waiting_llm")
        seen["waiting_rows"] = len(waiting)
        return httpx.Response(
            200,
            json={
                "choices": [{"message": {"role": "assistant", "content": "{}"}}],
                "usage": {"prompt_tokens": 1, "completion_tokens": 1, "total_tokens": 2},
            },
        )

    client = LlmClient(
        settings_for(DAAS_LLM_PROVIDER="bridge"),
        transport=httpx.MockTransport(transport),
        sleep=lambda _seconds: None,
        rng=lambda: 0.0,
    )

    def work(_message: InitMessage, _session: Any) -> None:
        client.complete(
            role="analysis",
            messages=(ChatMessage("user", "карта"),),
            schema_name="project_map",
            schema=SCHEMA,
        )

    consumer = consumer_for(
        store,
        work,
        settings=settings_for(DAAS_LLM_PROVIDER="bridge"),
        llm=client,
    )
    consumer.handle(delivery)
    consumer.stop()
    assert seen["acked"] is True
    assert seen["status"] == "waiting_llm"
    assert seen["step"] == "running"
    assert seen["step"] != "succeeded"
    assert seen["heartbeat"] == NOW
    assert seen["waiting_rows"] == 1
    assert store.step_status(JOB, "project_map") != "succeeded"
    assert store.job.status == "running"


def test_mock_provider_does_not_enter_waiting_llm() -> None:
    store = MemoryStore()

    def transport(request: httpx.Request) -> httpx.Response:
        del request
        assert store.job.status == "running"
        return httpx.Response(
            200,
            json={"choices": [{"message": {"role": "assistant", "content": "{}"}}]},
        )

    client = LlmClient(
        settings_for(),
        transport=httpx.MockTransport(transport),
        sleep=lambda _seconds: None,
        rng=lambda: 0.0,
    )

    def work(_message: InitMessage, session: Any) -> None:
        session.enter_waiting_llm("project_map")
        client.complete(
            role="analysis",
            messages=(ChatMessage("user", "карта"),),
            schema_name="project_map",
            schema=SCHEMA,
        )

    consumer = consumer_for(store, work, llm=client)
    consumer.handle(Delivery(message_body()))
    consumer.stop()
    assert store.job.status == "running"
    assert sse_rows(store, "job.waiting_llm") == []


def test_succeeded_step_is_not_demoted_to_waiting() -> None:
    store = MemoryStore()
    store.steps[(JOB, "project_map")] = "succeeded"

    def work(_message: InitMessage, session: Any) -> None:
        session.enter_waiting_llm("project_map")

    consumer = consumer_for(
        store,
        work,
        settings=settings_for(DAAS_LLM_PROVIDER="bridge"),
    )
    consumer.handle(Delivery(message_body()))
    consumer.stop()
    assert store.job.status == "running"
    assert store.step_status(JOB, "project_map") == "succeeded"
    assert sse_rows(store, "job.waiting_llm") == []


def test_ac_analyzer_018_heartbeat_stops_outside_running_and_waiting() -> None:
    store = MemoryStore()
    later = NOW + timedelta(seconds=15)

    def work(_message: InitMessage, _session: Any) -> None:
        assert consumer.write_heartbeat_if_active(JOB) is True
        store.job.status = "failed"
        assert consumer.write_heartbeat_if_active(JOB) is False
        store.job.status = "succeeded"
        assert consumer.write_heartbeat_if_active(JOB) is False
        store.job.status = "cancelled"
        assert consumer.write_heartbeat_if_active(JOB) is False
        store.job.status = "queued"
        assert consumer.write_heartbeat_if_active(JOB) is False

    consumer = consumer_for(store, work, clock=lambda: later)
    consumer.handle(Delivery(message_body()))
    consumer.stop()
    assert store.job.heartbeat_at == later
    assert store.job.heartbeat_writes == 2


def test_ac_analyzer_018_package_has_no_reaper() -> None:
    root = Path(__file__).resolve().parents[1] / "src" / "daas_analyzer"
    for path in root.rglob("*.py"):
        tree = ast.parse(path.read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
                assert "reap" not in node.name.lower()
    consumer = consumer_for(MemoryStore(), lambda _message, _session: None)
    assert not hasattr(consumer, "reap_stale_jobs")


def test_cancellation_between_steps_is_not_overwritten() -> None:
    store = MemoryStore()
    calls: list[str] = []

    def work(_message: InitMessage, session: Any) -> None:
        calls.append("start")
        store.job.status = "cancelled"
        if session.cancelled():
            calls.append("stop")
            return
        calls.append("next")
        raise GitAuth()

    consumer = consumer_for(store, work)
    consumer.handle(Delivery(message_body()))
    consumer.stop()
    assert calls == ["start", "stop"]
    assert store.job.status == "cancelled"
    assert store.job.attempt == 1
    assert broker_rows(store) == []
    assert sse_rows(store, "job.failed") == []


def test_run_init_job_returns_before_load_when_already_cancelled() -> None:
    message = parse_init_message(message_body())

    class Session:
        def __init__(self) -> None:
            self.message = message
            self.acked = True

        def cancelled(self) -> bool:
            return True

        def load_service(self) -> ServiceGitTarget | None:
            raise AssertionError("сервис не читается")

    run_init_job(
        message,
        Session(),
        settings=settings_for(),
        core_url="http://127.0.0.1:9",
        git_bin="git",
        checkout_root=Path("/tmp/daas-cancelled"),
    )


def test_cancelled_during_git_does_not_call_clone(tmp_path: Path) -> None:
    store = MemoryStore()
    record = tmp_path / "record.json"
    git_bin = write_recording_git(tmp_path / "bin")

    def flip() -> None:
        store.job.status = "cancelled"

    store.on_load = flip

    def work(message: InitMessage, session: Any) -> None:
        run_init_job(
            message,
            session,
            settings=settings_for(),
            core_url="http://127.0.0.1:9",
            git_bin=str(git_bin),
            checkout_root=tmp_path / "checkout",
        )

    os.environ["GIT_RECORD"] = str(record)
    try:
        consumer_for(store, work).handle(Delivery(message_body()))
    finally:
        os.environ.pop("GIT_RECORD", None)
    assert store.job.status == "cancelled"
    assert not record.exists()
    assert broker_rows(store) == []


def test_ac_analyzer_048_git_timeout_retries_and_auth_goes_to_dlq(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    record = tmp_path / "record.json"
    git_bin = write_recording_git(tmp_path / "bin")
    monkeypatch.setenv("GIT_RECORD", str(record))
    monkeypatch.setenv("GIT_SLEEP", "1")
    store = MemoryStore()
    store.service = ServiceGitTarget(
        repo_url="file:///demo/a-checkout",
        repo_path="",
        target_branch="main",
        target_branch_source="explicit",
    )
    with fixture_server(core_token(None)) as core:
        _run_git(store, tmp_path, git_bin, base_url(core), timeout="1")
    assert store.job.status == "queued"
    assert store.job.attempt == 2
    assert store.job.error_code == "GIT_CLONE"
    retry = broker_rows(store)
    assert len(retry) == 1
    assert retry[0].exchange == "daas.retry"
    assert retry[0].routing_key == "job.init"
    assert retry[0].expiration_ms == 10000
    assert retry[0].state == "pending"
    assert retry[0].payload["attempt"] == 2
    assert retry[0].payload["trace_id"] == TRACE
    assert set(retry[0].payload) == {
        "job_id",
        "service_id",
        "tenant_id",
        "kind",
        "attempt",
        "trace_id",
    }
    queued = sse_rows(store, "job.queued")
    assert len(queued) == 1
    assert queued[0].state == "published"
    assert queued[0].payload == {"job_id": JOB, "kind": "init"}

    auth = MemoryStore()
    bindir = tmp_path / "auth-bin"
    bindir.mkdir()
    git_path = bindir / "git"
    shutil.copyfile(ROOT / "testdata" / "git-reject-auth", git_path)
    git_path.chmod(0o755)
    with fixture_server(core_token(None)) as core:
        _run_git(auth, tmp_path, git_path, base_url(core), timeout="60")
    assert auth.job.status == "failed"
    assert auth.job.attempt == 1
    assert auth.job.error_code == "GIT_AUTH"
    dlq = broker_rows(auth)
    assert len(dlq) == 1
    assert dlq[0].exchange == "daas.dlx"
    assert dlq[0].routing_key == "dlq.job"
    assert dlq[0].expiration_ms is None
    assert dlq[0].payload["origin_routing_key"] == "job.init"
    assert dlq[0].payload["attempt"] == 1
    assert dlq[0].payload["message"]["attempt"] == 1
    failed = sse_rows(auth, "job.failed")
    assert len(failed) == 1
    assert failed[0].sse_event == "job.failed"
    assert failed[0].payload == {"job_id": JOB, "kind": "init", "error_code": "GIT_AUTH"}
    assert DEPLOY not in json.dumps(dlq[0].payload, ensure_ascii=False)


def test_fifth_temporary_git_failure_goes_to_dlq() -> None:
    store = MemoryStore(MemoryJob(status="queued", attempt=5))

    def work(_message: InitMessage, _session: Any) -> None:
        raise GitClone("Команда git прервана по таймауту", temporary=True)

    consumer_for(store, work).handle(Delivery(message_body(5)))
    assert store.job.status == "failed"
    assert store.job.attempt == 5
    assert store.job.error_code == "GIT_CLONE"
    assert broker_rows(store)[0].routing_key == "dlq.job"


def test_ac_analyzer_050_dim_mismatch_fails_and_unhandled_retries(
    capsys: pytest.CaptureFixture[str],
) -> None:
    store = MemoryStore()
    vector = [0.25] * 768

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

    def work(_message: InitMessage, session: Any) -> None:
        assert session.acked
        client.embed("checkout")

    consumer_for(store, work, llm=client).handle(Delivery(message_body()))
    assert store.job.status == "failed"
    assert store.job.error_code == "EMBEDDING_DIM_MISMATCH"
    assert store.job.attempt == 1
    assert isinstance(store.job.error_code, str)
    dlq = broker_rows(store)
    assert dlq[0].routing_key == "dlq.job"
    assert dlq[0].payload["error_message"]
    blob = json.dumps(dlq[0].payload, ensure_ascii=False) + capsys.readouterr().out
    assert "0.25" not in blob
    assert "sample-key" not in blob

    other = MemoryStore()

    def explode(_message: InitMessage, _session: Any) -> None:
        raise RuntimeError("sample-key leaked")

    consumer_for(other, explode).handle(Delivery(message_body()))
    assert other.job.status == "queued"
    assert other.job.error_code == "UNHANDLED"
    assert other.job.attempt == 2
    retry = broker_rows(other)
    assert retry[0].exchange == "daas.retry"
    assert "sample-key" not in json.dumps(retry[0].payload)
    assert "leaked" not in (other.job.error_message or "")
    assert other.job.error_message == "Необработанная ошибка шага"


def test_embedding_error_class_is_permanent() -> None:
    error = EmbeddingDimMismatch()
    assert error.code == "EMBEDDING_DIM_MISMATCH"


def test_ac_analyzer_051_core_500_and_404_do_not_clone_or_use_deploy_token(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    record = tmp_path / "record.json"
    git_bin = write_recording_git(tmp_path / "bin")
    monkeypatch.setenv("GIT_RECORD", str(record))
    monkeypatch.setenv("DAAS_TOKEN_ENCRYPTION_KEY", "encryption-secret")
    configured = settings_for(DAAS_GIT_DEPLOY_TOKEN=f"Bearer {DEPLOY}")

    def run(status: int) -> MemoryStore:
        store = MemoryStore()
        with fixture_server(core_token(None, status=status)) as core:
            _run_git(
                store,
                tmp_path,
                git_bin,
                base_url(core),
                timeout="60",
                settings=configured,
            )
        return store

    temporary = run(500)
    assert not record.exists()
    assert temporary.job.status == "queued"
    assert temporary.job.error_code == "GIT_CREDENTIAL"
    assert temporary.job.attempt == 2
    assert broker_rows(temporary)[0].exchange == "daas.retry"
    assert DEPLOY not in capsys.readouterr().out

    permanent = run(404)
    assert not record.exists()
    assert permanent.job.status == "failed"
    assert permanent.job.error_code == "GIT_CREDENTIAL"
    assert permanent.job.attempt == 1
    assert broker_rows(permanent)[0].routing_key == "dlq.job"
    assert sse_rows(permanent, "job.failed")[0].payload["error_code"] == "GIT_CREDENTIAL"


def test_begin_failure_does_not_ack_and_hides_exception_text(
    capsys: pytest.CaptureFixture[str],
) -> None:
    store = MemoryStore()
    store.fail_begin = RuntimeError("amqp://secret@rabbit")
    delivery = Delivery(message_body())
    consumer_for(store, lambda _message, _session: None).handle(delivery)
    assert delivery.acked is False
    out = capsys.readouterr().out
    assert "secret" not in out
    assert "amqp://" not in out

    store.fail_begin = DatabaseUnreachable()
    delivery = Delivery(message_body())
    consumer_for(store, lambda _message, _session: None).handle(delivery)
    assert delivery.acked is False


def test_heartbeat_error_does_not_log_the_exception(
    capsys: pytest.CaptureFixture[str],
) -> None:
    store = MemoryStore()
    consumer = consumer_for(store, lambda _message, _session: None)
    consumer.handle(Delivery(message_body()))
    store.fail_heartbeat = RuntimeError("postgres://secret@db")
    assert consumer.beat_once(JOB) is True
    consumer.stop()
    out = capsys.readouterr().out
    assert "secret" not in out
    assert "postgres://" not in out


def test_bind_init_queue_prefetches_one_and_acks_manually() -> None:
    seen: dict[str, object] = {}

    class Channel:
        def basic_qos(self, prefetch_count: int) -> None:
            seen["prefetch"] = prefetch_count

        def basic_consume(
            self,
            queue: str,
            on_message_callback: Callable[..., None],
            auto_ack: bool,
        ) -> None:
            seen["queue"] = queue
            seen["auto_ack"] = auto_ack
            seen["callback"] = on_message_callback

        def start_consuming(self) -> None:
            return None

        def basic_ack(self, delivery_tag: int) -> None:
            seen["tag"] = delivery_tag

    channel = Channel()
    bind_init_queue(channel, 1, lambda *_args: None)
    assert seen["prefetch"] == 1
    assert seen["queue"] == "q.init"
    assert seen["auto_ack"] is False


def test_serve_acks_one_message_and_retries_without_url(
    capsys: pytest.CaptureFixture[str],
) -> None:
    store = MemoryStore()
    consumer = consumer_for(store, lambda _message, _session: None)
    calls = {"n": 0}

    class Method:
        delivery_tag = 7

    class Channel:
        def basic_qos(self, prefetch_count: int) -> None:
            assert prefetch_count == 1

        def basic_consume(
            self,
            queue: str,
            on_message_callback: Callable[..., None],
            auto_ack: bool,
        ) -> None:
            self.callback = on_message_callback

        def start_consuming(self) -> None:
            self.callback(self, Method(), None, message_body())
            consumer.stop()

        def basic_ack(self, delivery_tag: int) -> None:
            assert delivery_tag == 7
            calls["n"] += 1

    class Connection:
        def channel(self) -> Channel:
            return Channel()

        def close(self) -> None:
            return None

    def connect() -> Connection:
        if calls["n"] == 0 and "raised" not in calls:
            calls["raised"] = 1
            raise ConnectionError("amqp://secret@rabbit")
        return Connection()

    def pause(_seconds: float) -> None:
        if calls["n"]:
            consumer.stop()

    consumer.serve(connect=connect, pause=pause)
    assert calls["n"] == 1
    assert store.job.status == "running"
    out = capsys.readouterr().out
    assert "secret" not in out
    assert "amqp://" not in out


def test_terminal_job_is_acked_without_work() -> None:
    store = MemoryStore(MemoryJob(status="succeeded", attempt=3))
    called = False

    def work(_message: InitMessage, _session: Any) -> None:
        nonlocal called
        called = True

    delivery = Delivery(message_body())
    consumer_for(store, work).handle(delivery)
    assert delivery.acked is True
    assert called is False
    assert store.job.status == "succeeded"
    assert store.job.attempt == 3


def test_missing_job_is_not_acked() -> None:
    store = MemoryStore()
    store.absent = True
    delivery = Delivery(message_body())
    consumer_for(store, lambda _message, _session: None).handle(delivery)
    assert delivery.acked is False


def test_unknown_status_is_not_acked() -> None:
    store = MemoryStore(MemoryJob(status="batching"))
    delivery = Delivery(message_body())
    consumer_for(store, lambda _message, _session: None).handle(delivery)
    assert delivery.acked is False
    assert store.job.status == "batching"


def test_cancel_during_wait_and_failure_does_not_overwrite() -> None:
    store = MemoryStore()

    def transport(request: httpx.Request) -> httpx.Response:
        del request
        store.job.status = "cancelled"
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

    def work(_message: InitMessage, _session: Any) -> None:
        client.complete(
            role="analysis",
            messages=(ChatMessage("user", "карта"),),
            schema_name="project_map",
            schema=SCHEMA,
        )

    consumer = consumer_for(
        store,
        work,
        settings=settings_for(DAAS_LLM_PROVIDER="bridge"),
        llm=client,
    )
    consumer.handle(Delivery(message_body()))
    consumer.stop()
    assert store.job.status == "cancelled"
    assert broker_rows(store) == []

    other = MemoryStore()

    def fail(_message: InitMessage, session: Any) -> None:
        other.job.status = "cancelled"
        session.enter_waiting_llm("modules")
        raise GitAuth()

    consumer_for(other, fail, settings=settings_for(DAAS_LLM_PROVIDER="bridge")).handle(
        Delivery(message_body())
    )
    assert other.job.status == "cancelled"
    assert other.job.attempt == 1
    assert broker_rows(other) == []


def test_settlement_skips_job_that_already_left_active_states() -> None:
    store = MemoryStore()

    def boom(_message: InitMessage, _session: Any) -> None:
        store.job.status = "succeeded"
        raise GitAuth()

    consumer_for(store, boom).handle(Delivery(message_body()))
    assert store.job.status == "succeeded"
    assert store.job.attempt == 1
    assert broker_rows(store) == []


def test_missing_service_is_unhandled_retry() -> None:
    store = MemoryStore()
    store.service = None

    def work(message: InitMessage, session: Any) -> None:
        run_init_job(
            message,
            session,
            settings=settings_for(),
            core_url="http://127.0.0.1:9",
            git_bin="git",
            checkout_root=Path("/tmp/daas-missing"),
        )

    consumer_for(store, work).handle(Delivery(message_body()))
    assert store.job.status == "queued"
    assert store.job.error_code == "UNHANDLED"
    assert store.job.attempt == 2


def test_parse_rejects_bad_identity_and_trace() -> None:
    payload = json.loads(message_body())
    payload["job_id"] = "not-a-uuid"
    with pytest.raises(ValueError):
        parse_init_message(json.dumps(payload).encode())
    payload = json.loads(message_body())
    payload["kind"] = "update"
    with pytest.raises(ValueError):
        parse_init_message(json.dumps(payload).encode())
    payload = json.loads(message_body())
    payload["trace_id"] = ""
    with pytest.raises(ValueError):
        parse_init_message(json.dumps(payload).encode())
    payload["trace_id"] = "x" * 201
    with pytest.raises(ValueError):
        parse_init_message(json.dumps(payload).encode())
    payload = json.loads(message_body())
    payload["attempt"] = 0
    with pytest.raises(ValueError):
        parse_init_message(json.dumps(payload).encode())


def test_default_clock_and_duplicate_ack() -> None:
    store = MemoryStore()
    consumer = InitConsumer(store, settings_for(), lambda _message, _session: None)
    consumer.handle(Delivery(message_body()))
    consumer.stop()
    assert store.job.heartbeat_at is not None
    assert store.job.heartbeat_at.tzinfo is not None

    class Channel:
        def __init__(self) -> None:
            self.acks = 0

        def basic_ack(self, delivery_tag: int) -> None:
            del delivery_tag
            self.acks += 1

    channel = Channel()
    delivery = _AmqpDelivery(channel, 3, b"{}")
    delivery.ack()
    delivery.ack()
    assert channel.acks == 1


def test_heartbeat_loop_stops_after_terminal_status() -> None:
    store = MemoryStore()

    def work(_message: InitMessage, _session: Any) -> None:
        store.job.status = "failed"
        time.sleep(0.25)

    consumer = consumer_for(store, work)
    consumer._beats._interval = 0.02
    consumer.handle(Delivery(message_body()))
    consumer.stop()
    assert store.job.status == "failed"


def test_serve_stops_when_connection_fails(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    store = MemoryStore()
    consumer = consumer_for(store, lambda _message, _session: None)

    def connect() -> object:
        consumer.stop()
        raise ConnectionError("amqp://secret@rabbit")

    consumer.serve(connect=connect)
    out = capsys.readouterr().out
    assert "secret" not in out

    def connect_later() -> object:
        raise ConnectionError("down")

    def sleep(seconds: float) -> None:
        del seconds
        consumer.stop()

    consumer._stopped.clear()
    monkeypatch.setattr("daas_analyzer.mq.consumer.time.sleep", sleep)
    consumer.serve(connect=connect_later)


def test_serve_logs_close_failure_without_secrets(capsys: pytest.CaptureFixture[str]) -> None:
    store = MemoryStore()
    consumer = consumer_for(store, lambda _message, _session: None)

    class Channel:
        def basic_qos(self, prefetch_count: int) -> None:
            del prefetch_count

        def basic_consume(
            self,
            queue: str,
            on_message_callback: Callable[..., None],
            auto_ack: bool,
        ) -> None:
            del queue, auto_ack
            self.callback = on_message_callback

        def start_consuming(self) -> None:
            consumer.stop()

    class Connection:
        def channel(self) -> Channel:
            return Channel()

        def close(self) -> None:
            raise RuntimeError("amqp://secret@rabbit")

    consumer.serve(connect=Connection)
    out = capsys.readouterr().out
    assert "secret" not in out
    assert "amqp://" not in out


def test_connect_rabbit_does_not_hang_on_closed_port() -> None:
    with pytest.raises(pika.exceptions.AMQPConnectionError):
        connect_rabbit("amqp://guest:guest@127.0.0.1:1/", 5)


def test_default_connector_is_used(monkeypatch: pytest.MonkeyPatch) -> None:
    store = MemoryStore()
    consumer = consumer_for(store, lambda _message, _session: None)

    def fake(url: str, heartbeat: int) -> object:
        assert url.startswith("amqp://")
        assert heartbeat == 30
        consumer.stop()
        raise ConnectionError("down")

    monkeypatch.setattr("daas_analyzer.mq.consumer.connect_rabbit", fake)
    consumer.serve()


def _run_git(
    store: MemoryStore,
    tmp_path: Path,
    git_bin: Path,
    core_url: str,
    *,
    timeout: str,
    settings: Settings | None = None,
) -> None:
    configured = (
        settings if settings is not None else settings_for(DAAS_GIT_HTTP_TIMEOUT_SEC=timeout)
    )
    if settings is None:
        configured = settings_for(DAAS_GIT_HTTP_TIMEOUT_SEC=timeout)

    def work(message: InitMessage, session: Any) -> None:
        assert session.acked
        run_init_job(
            message,
            session,
            settings=configured,
            core_url=core_url,
            git_bin=str(git_bin),
            checkout_root=tmp_path / "checkout",
        )

    consumer = consumer_for(store, work, settings=configured)
    try:
        consumer.handle(Delivery(message_body()))
    finally:
        consumer.stop()
