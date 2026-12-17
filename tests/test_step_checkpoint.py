"""Чекпоинты шагов init: тот же input_hash не вызывает модель."""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx
import pytest

from daas_analyzer.config import load_settings
from daas_analyzer.domain.models import JobCheckpoint, LlmCall, StepCheckpoint
from daas_analyzer.llm.client import ChatMessage, LlmClient
from daas_analyzer.llm.step import canonical_input_hash, checkpoint_reusable, execute_step
from daas_analyzer.log import configure_logging
from daas_analyzer.pipelines.init import StepPlan, resume_init_steps

JOB_ID = "00000000-0000-4000-8000-000000000611"
SERVICE_ID = "00000000-0000-4000-8000-000000000612"
COMMIT = "a" * 40
OTHER_COMMIT = "b" * 40
PROMPT_MARKER = "PROMPT-MARKER-НЕ-ЛОГ"
SAVED_NAME = "сохраненный-модуль"
SCHEMA: dict[str, Any] = {
    "type": "object",
    "additionalProperties": False,
    "required": ["name"],
    "properties": {"name": {"type": "string", "minLength": 1}},
}
VALID = {"name": "checkout"}
VALID_TEXT = json.dumps(VALID, ensure_ascii=False, separators=(",", ":"))
USAGE = {"prompt_tokens": 1, "completion_tokens": 2, "total_tokens": 3}
KNOWN_MODULES_HASH = "f8d86a5472d10bf28f82544924fbc73a19bb2dc3e91f84619fde4f7bab934091"
INIT_CODES = (
    "project_map",
    "modules",
    "api",
    "integrations",
    "documentation",
    "chunks",
)


@pytest.fixture(autouse=True)
def _bind_logs() -> None:
    configure_logging("info")


class Script:
    """Очередь ответов мока. Лишний вызов виден по пустой очереди."""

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


class MemoryStepStore:
    """Память вместо PostgreSQL. Сохраняет порядок записей."""

    def __init__(self, rows: Mapping[str, StepCheckpoint] | None = None) -> None:
        self.rows = dict(rows or {})
        self.saves: list[tuple[str, str, StepCheckpoint]] = []

    def load(self, job_id: str) -> dict[str, StepCheckpoint]:
        assert job_id == JOB_ID
        return dict(self.rows)

    def save(self, job_id: str, service_id: str, step: StepCheckpoint) -> None:
        self.rows[step.step_code] = step
        self.saves.append((job_id, service_id, step))


class Clock:
    def __init__(self) -> None:
        self.moment = datetime(2026, 12, 17, 6, 0, tzinfo=UTC)

    def __call__(self) -> datetime:
        current = self.moment
        self.moment = current + timedelta(seconds=1)
        return current


def _client(script: Script) -> LlmClient:
    settings = load_settings(
        {
            "DAAS_ANALYZER_DATABASE_URL": (
                "postgres://daas_analyzer:change-me@postgres:5432/daas?sslmode=disable"
            ),
            "DAAS_RABBITMQ_URL": "amqp://daas:change-me@rabbitmq:5672/",
            "DAAS_LLM_PROVIDER": "mock",
            "DAAS_LLM_MAX_RETRIES": "3",
        }
    )
    return LlmClient(
        settings,
        transport=httpx.MockTransport(script),
        rng=lambda: 0.0,
        sleep=lambda _seconds: None,
    )


def _chat(
    content: str, usage: Mapping[str, Any] | None = None, status: int = 200
) -> httpx.Response:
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
    return httpx.Response(status, json=body)


def _error(status: int) -> httpx.Response:
    return httpx.Response(status, json={"error": {"message": "fail", "type": "api"}})


def _messages(text: str) -> tuple[ChatMessage, ...]:
    return (ChatMessage("user", text),)


def _plan(step_code: str, commit_sha: str, text: str) -> StepPlan:
    return StepPlan(
        step_code=step_code,
        schema_name=step_code,
        role="analysis",
        messages=_messages(text),
        schema=SCHEMA,
        commit_sha=commit_sha,
    )


def _saved(
    step_code: str,
    digest: str,
    name: str,
    *,
    status: str = "succeeded",
    tokens: int = 4,
) -> StepCheckpoint:
    return StepCheckpoint(
        step_code=step_code,
        status=status,
        output={
            "usage_estimated": False,
            "content": {"name": name},
            "tokens": tokens,
        },
        token_usage=tokens if status == "succeeded" else 0,
        calls=(),
        input_hash=digest,
    )


def _job(**overrides: Any) -> JobCheckpoint:
    job = JobCheckpoint(job_id=JOB_ID, service_id=SERVICE_ID, status="running", attempt=1)
    for key, value in overrides.items():
        setattr(job, key, value)
    return job


def _schema_names(requests: Sequence[httpx.Request]) -> list[str]:
    names: list[str] = []
    for request in requests:
        payload = json.loads(request.content.decode("utf-8"))
        names.append(payload["response_format"]["json_schema"]["name"])
    return names


def _resume(
    script: Script,
    plans: Sequence[StepPlan],
    store: MemoryStepStore,
    job: JobCheckpoint | None = None,
    clock: Clock | None = None,
) -> JobCheckpoint:
    return resume_init_steps(
        job or _job(),
        _client(script),
        plans,
        store,
        clock=clock or Clock(),
    )


def test_canonical_hash_locks_commit_schema_and_messages() -> None:
    messages = _messages("модули")
    digest = canonical_input_hash(
        commit_sha=COMMIT,
        schema_name="modules",
        messages=messages,
    )
    assert digest == KNOWN_MODULES_HASH
    assert digest == canonical_input_hash(
        commit_sha=COMMIT,
        schema_name="modules",
        messages=messages,
    )
    assert digest != canonical_input_hash(
        commit_sha=OTHER_COMMIT,
        schema_name="modules",
        messages=messages,
    )
    assert digest != canonical_input_hash(
        commit_sha=COMMIT,
        schema_name="api",
        messages=messages,
    )
    assert digest != canonical_input_hash(
        commit_sha=COMMIT,
        schema_name="modules",
        messages=_messages("другие"),
    )
    swapped = canonical_input_hash(
        commit_sha=COMMIT,
        schema_name="modules",
        messages=(ChatMessage("user", "б"), ChatMessage("system", "а")),
    )
    ordered = canonical_input_hash(
        commit_sha=COMMIT,
        schema_name="modules",
        messages=(ChatMessage("system", "а"), ChatMessage("user", "б")),
    )
    assert swapped != ordered


def test_checkpoint_reusable_only_when_succeeded_and_hash_matches() -> None:
    digest = "ab" * 32
    done = _saved("modules", digest, SAVED_NAME)
    assert checkpoint_reusable(done, digest) is True
    assert checkpoint_reusable(done, "cd" * 32) is False
    assert checkpoint_reusable(None, digest) is False
    assert checkpoint_reusable(done, None) is False
    assert checkpoint_reusable(done, "") is False
    blank = _saved("modules", digest, SAVED_NAME)
    blank.input_hash = None
    assert checkpoint_reusable(blank, digest) is False
    for status in ("failed", "running", "pending", "skipped"):
        assert (
            checkpoint_reusable(_saved("modules", digest, SAVED_NAME, status=status), digest)
            is False
        )


def test_ac_analyzer_002_matching_hash_does_not_put_llm_in_call_log(
    capsys: pytest.CaptureFixture[str],
) -> None:
    messages = _messages(PROMPT_MARKER)
    digest = canonical_input_hash(commit_sha=COMMIT, schema_name="modules", messages=messages)
    saved = _saved("modules", digest, SAVED_NAME, tokens=7)
    job = _job(token_usage=7)
    job.steps["modules"] = saved
    script = Script([])
    result = execute_step(
        job,
        _client(script),
        step_code="modules",
        role="analysis",
        messages=messages,
        schema=SCHEMA,
        schema_name="modules",
        input_hash=digest,
    )
    assert script.requests == []
    assert result.steps["modules"].status == "succeeded"
    assert result.steps["modules"].calls == ()
    assert result.steps["modules"].output["content"]["name"] == SAVED_NAME
    assert result.steps["modules"].input_hash == digest
    assert result.token_usage == 7
    assert result.error_code is None
    logged = capsys.readouterr().out
    assert PROMPT_MARKER not in logged
    assert SAVED_NAME not in logged
    assert "change-me" not in logged
    line = json.loads(logged.strip().splitlines()[-1])
    assert line["msg"] == "Шаг пропущен, чекпоинт совпал"
    assert line["event_type"] == "step_checkpoint"
    assert line["step"] == "modules"
    assert line["job_id"] == JOB_ID
    assert line["schema"] == "modules"
    assert line["service"] == "daas-analyzer"
    assert line["level"] == "info"
    assert "llm_call" not in logged


def test_ac_analyzer_001_resume_skips_done_steps_and_restarts_api() -> None:
    map_messages = _messages("карта")
    module_messages = _messages("модули")
    api_messages = _messages("контракты")
    map_hash = canonical_input_hash(
        commit_sha=COMMIT, schema_name="project_map", messages=map_messages
    )
    module_hash = canonical_input_hash(
        commit_sha=COMMIT, schema_name="modules", messages=module_messages
    )
    api_hash = canonical_input_hash(commit_sha=COMMIT, schema_name="api", messages=api_messages)
    store = MemoryStepStore(
        {
            "project_map": _saved("project_map", map_hash, "карта", tokens=5),
            "modules": _saved("modules", module_hash, SAVED_NAME, tokens=7),
            "api": _saved("api", api_hash, "черновик", status="running"),
        }
    )
    script = Script([_chat(VALID_TEXT, usage=USAGE)])
    result = _resume(
        script,
        [
            _plan("project_map", COMMIT, "карта"),
            _plan("modules", COMMIT, "модули"),
            _plan("api", COMMIT, "контракты"),
        ],
        store,
        _job(token_usage=12),
    )
    assert _schema_names(script.requests) == ["api"]
    assert result.steps["project_map"].output["content"]["name"] == "карта"
    assert result.steps["modules"].output["content"]["name"] == SAVED_NAME
    assert result.steps["modules"].calls == ()
    assert result.steps["api"].status == "succeeded"
    assert result.steps["api"].output["content"] == VALID
    assert result.steps["api"].input_hash == api_hash
    assert result.steps["api"].calls[0].schema_name == "api"
    assert [step.step_code for _job_id, _service_id, step in store.saves] == ["api", "api"]
    assert [step.status for _job_id, _service_id, step in store.saves] == ["running", "succeeded"]
    assert store.rows["project_map"].output["content"]["name"] == "карта"
    assert store.rows["modules"].status == "succeeded"
    assert result.token_usage == 15
    assert result.error_code is None


def test_changed_input_hash_reruns_and_updates_checkpoint() -> None:
    old_hash = canonical_input_hash(
        commit_sha=COMMIT, schema_name="modules", messages=_messages("модули")
    )
    new_hash = canonical_input_hash(
        commit_sha=OTHER_COMMIT, schema_name="modules", messages=_messages("модули")
    )
    assert old_hash != new_hash
    store = MemoryStepStore({"modules": _saved("modules", old_hash, "старый", tokens=9)})
    script = Script([_chat(VALID_TEXT, usage=USAGE)])
    result = _resume(script, [_plan("modules", OTHER_COMMIT, "модули")], store, _job(token_usage=9))
    assert _schema_names(script.requests) == ["modules"]
    assert result.steps["modules"].status == "succeeded"
    assert result.steps["modules"].input_hash == new_hash
    assert result.steps["modules"].output["content"] == VALID
    assert store.rows["modules"].input_hash == new_hash
    assert store.rows["modules"].output["content"] == VALID
    assert result.token_usage == 12


@pytest.mark.parametrize("status", ["failed", "running", "pending", "skipped"])
def test_incomplete_step_with_same_hash_reruns_and_updates_checkpoint(status: str) -> None:
    messages = _messages("модули")
    digest = canonical_input_hash(commit_sha=COMMIT, schema_name="modules", messages=messages)
    store = MemoryStepStore({"modules": _saved("modules", digest, "черновик", status=status)})
    script = Script([_chat(VALID_TEXT, usage=USAGE)])
    result = _resume(script, [_plan("modules", COMMIT, "модули")], store)
    assert len(script.requests) == 1
    assert result.steps["modules"].status == "succeeded"
    assert result.steps["modules"].input_hash == digest
    assert result.steps["modules"].output["content"] == VALID
    assert result.steps["modules"].error_code is None
    assert store.rows["modules"].status == "succeeded"
    assert store.rows["modules"].output["content"] == VALID


def test_missing_checkpoint_runs_and_second_resume_is_idempotent() -> None:
    store = MemoryStepStore()
    script = Script([_chat(VALID_TEXT, usage=USAGE)])
    clock = Clock()
    first = _resume(script, [_plan("modules", COMMIT, "модули")], store, clock=clock)
    assert len(script.requests) == 1
    assert first.steps["modules"].status == "succeeded"
    started = first.steps["modules"].started_at
    finished = first.steps["modules"].finished_at
    assert started == datetime(2026, 12, 17, 6, 0, tzinfo=UTC)
    assert finished == datetime(2026, 12, 17, 6, 0, 1, tzinfo=UTC)
    saves_after_first = len(store.saves)
    second = _resume(script, [_plan("modules", COMMIT, "модули")], store, first, clock=clock)
    assert len(script.requests) == 1
    assert len(store.saves) == saves_after_first
    assert second.steps["modules"].output == first.steps["modules"].output
    assert second.steps["modules"].input_hash == first.steps["modules"].input_hash
    assert second.token_usage == first.token_usage


def test_init_steps_run_in_fixed_order_until_one_fails() -> None:
    script = Script([_chat(VALID_TEXT, usage=USAGE) for _ in INIT_CODES])
    store = MemoryStepStore()
    result = _resume(script, [_plan(code, COMMIT, code) for code in INIT_CODES], store)
    assert _schema_names(script.requests) == list(INIT_CODES)
    assert [result.steps[code].status for code in INIT_CODES] == ["succeeded"] * 6
    again = Script([])
    second = _resume(again, [_plan(code, COMMIT, code) for code in INIT_CODES], store, result)
    assert again.requests == []
    assert second.steps["chunks"].status == "succeeded"

    failed_store = MemoryStepStore()
    failed_script = Script(
        [
            _chat(VALID_TEXT, usage=USAGE),
            _error(401),
            _chat(VALID_TEXT, usage=USAGE),
        ]
    )
    failed = _resume(
        failed_script,
        [
            _plan("project_map", COMMIT, "карта"),
            _plan("modules", COMMIT, "модули"),
            _plan("api", COMMIT, "контракты"),
        ],
        failed_store,
    )
    assert _schema_names(failed_script.requests) == ["project_map", "modules"]
    assert failed.steps["project_map"].status == "succeeded"
    assert failed.steps["modules"].status == "failed"
    assert failed.steps["modules"].error_code == "LLM_AUTH"
    assert "api" not in failed.steps
    assert failed.error_code == "LLM_AUTH"
    assert failed.status == "failed"
    assert failed.attempt == 1
    assert failed_store.rows["project_map"].status == "succeeded"
    assert failed_store.rows["modules"].status == "failed"


def test_budget_blocks_step_without_model_call_and_without_new_row() -> None:
    store = MemoryStepStore()
    script = Script([])
    result = _resume(
        script,
        [_plan("project_map", COMMIT, "карта")],
        store,
        _job(token_usage=1000000),
    )
    assert script.requests == []
    assert result.error_code == "TOKEN_BUDGET_EXCEEDED"
    assert result.status == "failed"
    assert "project_map" not in result.steps
    assert store.saves == []


def test_cached_step_is_returned_even_when_job_budget_is_exhausted() -> None:
    digest = canonical_input_hash(
        commit_sha=COMMIT, schema_name="modules", messages=_messages("модули")
    )
    store = MemoryStepStore({"modules": _saved("modules", digest, SAVED_NAME, tokens=1000000)})
    script = Script([])
    result = _resume(
        script,
        [_plan("modules", COMMIT, "модули")],
        store,
        _job(token_usage=1000000),
    )
    assert script.requests == []
    assert result.error_code is None
    assert result.steps["modules"].output["content"]["name"] == SAVED_NAME


@pytest.mark.parametrize(
    "codes",
    [
        ("api", "modules"),
        ("project_map", "api"),
        ("triage",),
    ],
)
def test_resume_rejects_broken_step_order(codes: tuple[str, ...]) -> None:
    store = MemoryStepStore()
    plans = [
        StepPlan(
            step_code=code,
            schema_name=code,
            role="analysis",
            messages=_messages(code),
            schema=SCHEMA,
            commit_sha=COMMIT,
        )
        for code in codes
    ]
    with pytest.raises(ValueError, match="Порядок шагов init нарушен"):
        _resume(Script([]), plans, store)


def test_resume_requires_job_identifiers() -> None:
    store = MemoryStepStore()
    with pytest.raises(ValueError, match="идентификатор"):
        resume_init_steps(
            JobCheckpoint(),
            _client(Script([])),
            [_plan("modules", COMMIT, "модули")],
            store,
        )


def test_naive_clock_is_rejected() -> None:
    store = MemoryStepStore()

    def naive() -> datetime:
        return datetime(2026, 12, 17, 6, 0)

    with pytest.raises(ValueError, match="временной зоной"):
        resume_init_steps(
            _job(),
            _client(Script([_chat(VALID_TEXT, usage=USAGE)])),
            [_plan("modules", COMMIT, "модули")],
            store,
            clock=naive,
        )


def test_skip_keeps_historical_calls_without_new_request() -> None:
    messages = _messages("модули")
    digest = canonical_input_hash(commit_sha=COMMIT, schema_name="modules", messages=messages)
    previous = LlmCall(
        role="ANALYSIS",
        model="anthropic/claude-sonnet-5",
        schema_name="modules",
        http_status=200,
        attempt=1,
    )
    saved = _saved("modules", digest, SAVED_NAME)
    saved.calls = (previous,)
    job = _job()
    job.steps["modules"] = saved
    script = Script([])
    result = execute_step(
        job,
        _client(script),
        step_code="modules",
        role="analysis",
        messages=messages,
        schema=SCHEMA,
        schema_name="modules",
        input_hash=digest,
    )
    assert script.requests == []
    assert result.steps["modules"].calls == (previous,)


def test_empty_plan_list_does_not_call_store_save() -> None:
    store = MemoryStepStore()
    result = _resume(Script([]), [], store)
    assert result.status == "running"
    assert store.saves == []
