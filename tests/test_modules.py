"""Шаг modules: каталоги, схема, чекпоинт и повтор без LLM."""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import httpx
import pytest
from jsonschema import Draft202012Validator

from daas_analyzer.config import load_settings
from daas_analyzer.domain.models import JobCheckpoint, StepCheckpoint
from daas_analyzer.llm.client import LlmClient
from daas_analyzer.llm.step import canonical_input_hash
from daas_analyzer.log import configure_logging
from daas_analyzer.pipelines.steps.modules import (
    ModulesInput,
    build_modules_messages,
    collect_modules_input,
    execute_modules,
    load_modules_schema,
)

JOB_ID = "00000000-0000-4000-8000-000000000811"
SERVICE_ID = "00000000-0000-4000-8000-000000000812"
COMMIT = "c" * 40
OTHER_COMMIT = "d" * 40
SECRET = "super-secret-llm-key"
MARKER = "PROMPT-MARKER-НЕ-ЛОГ"
SUMMARY = "УникальныйКаталогМодулей42"
ROOT = Path(__file__).resolve().parents[1]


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


class MemorySteps:
    """Память job_step. Сохраняет порядок записей."""

    def __init__(self, rows: Mapping[str, StepCheckpoint] | None = None) -> None:
        self.rows = dict(rows or {})
        self.saves: list[StepCheckpoint] = []

    def load(self, job_id: str) -> dict[str, StepCheckpoint]:
        assert job_id == JOB_ID
        return dict(self.rows)

    def save(self, job_id: str, service_id: str, step: StepCheckpoint) -> None:
        assert job_id == JOB_ID
        assert service_id == SERVICE_ID
        self.rows[step.step_code] = step
        self.saves.append(step)


class Clock:
    def __init__(self) -> None:
        self.moment = datetime(2026, 12, 17, 10, 0, tzinfo=UTC)

    def __call__(self) -> datetime:
        current = self.moment
        self.moment = current + timedelta(seconds=1)
        return current


def _client(
    script: Script,
    *,
    ceiling: str = "120000",
    retries: str = "0",
    sleep: Any = None,
) -> LlmClient:
    settings = load_settings(
        {
            "DAAS_ANALYZER_DATABASE_URL": (
                "postgres://daas_analyzer:change-me@postgres:5432/daas?sslmode=disable"
            ),
            "DAAS_RABBITMQ_URL": "amqp://daas:change-me@rabbitmq:5672/",
            "DAAS_LLM_PROVIDER": "mock",
            "DAAS_LLM_API_KEY": SECRET,
            "DAAS_LLM_MAX_RETRIES": retries,
            "DAAS_STEP_TOKEN_CEILING_MODULES": ceiling,
        }
    )
    return LlmClient(
        settings,
        transport=httpx.MockTransport(script),
        rng=lambda: 0.0,
        sleep=sleep or (lambda _seconds: None),
    )


def _chat(document: Mapping[str, Any], *, usage: Mapping[str, int] | None = None) -> httpx.Response:
    body: dict[str, Any] = {
        "id": "chatcmpl-test",
        "object": "chat.completion",
        "choices": [
            {
                "index": 0,
                "message": {
                    "role": "assistant",
                    "content": json.dumps(document, ensure_ascii=False),
                },
                "finish_reason": "stop",
            }
        ],
    }
    if usage is not None:
        body["usage"] = dict(usage)
    else:
        body["usage"] = {"prompt_tokens": 1, "completion_tokens": 2, "total_tokens": 3}
    return httpx.Response(200, json=body)


def _error(status: int) -> httpx.Response:
    return httpx.Response(status, json={"error": {"message": "fail", "type": "api"}})


def _project_map() -> dict[str, Any]:
    return {
        "name": "checkout",
        "description_ru": MARKER,
        "languages": ["go"],
        "stack": [{"name": "go", "version": "1.23"}],
        "entrypoints": ["cmd/checkout/main.go"],
        "unparsed_files": [],
    }


def _catalog(**overrides: Any) -> dict[str, Any]:
    document: dict[str, Any] = {
        "modules": [
            {
                "name": "api",
                "path": "api",
                "summary_ru": SUMMARY,
                "depends_on": ["store"],
            },
            {
                "name": "store",
                "path": "store",
                "summary_ru": "Хранение заказа.",
                "depends_on": [],
            },
        ]
    }
    document.update(overrides)
    return document


def _source(**overrides: Any) -> ModulesInput:
    payload = ModulesInput(
        repo_path="",
        commit_sha=COMMIT,
        project_map=_project_map(),
        directories=("api", "api/http", "store", "tests"),
    )
    for key, value in overrides.items():
        object.__setattr__(payload, key, value)
    return payload


def _job(**overrides: Any) -> JobCheckpoint:
    job = JobCheckpoint(job_id=JOB_ID, service_id=SERVICE_ID, status="running", attempt=1)
    for key, value in overrides.items():
        setattr(job, key, value)
    return job


def _run(
    script: Script,
    store: MemorySteps,
    source: ModulesInput | None = None,
    *,
    ceiling: str = "120000",
    retries: str = "0",
    sleep: Any = None,
    job: JobCheckpoint | None = None,
    fixture_key: str = "",
) -> JobCheckpoint:
    return execute_modules(
        job or _job(),
        _client(script, ceiling=ceiling, retries=retries, sleep=sleep),
        store,
        source or _source(),
        clock=Clock(),
        fixture_key=fixture_key,
    )


def _body(request: httpx.Request) -> dict[str, Any]:
    payload = json.loads(request.content.decode("utf-8"))
    assert isinstance(payload, dict)
    return payload


def test_schema_accepts_fixture_and_rejects_incomplete_object() -> None:
    schema = load_modules_schema()
    example = json.loads((ROOT / "testdata/modules.json").read_text(encoding="utf-8"))
    Draft202012Validator(schema).validate(example)
    errors = list(Draft202012Validator(schema).iter_errors({"name": "api"}))
    assert errors
    assert schema["additionalProperties"] is False
    assert schema["required"] == ["modules"]
    assert schema["title"] == "modules"


def test_modules_prompt_states_russian_rules() -> None:
    text = (ROOT / "src/daas_analyzer/prompts/modules.md").read_text(encoding="utf-8")
    assert "Роль: ANALYSIS" in text
    assert "commit_sha" in text
    assert "project_map" in text
    assert "Один модуль - один каталог." in text
    assert "тесты" in text
    assert "\u2014" not in text
    assert "\u2013" not in text


def test_ac_analyzer_038_restart_skips_llm_and_keeps_catalog(
    capsys: pytest.CaptureFixture[str],
) -> None:
    catalog = _catalog()
    script = Script([_chat(catalog)])
    store = MemorySteps()
    source = _source()
    first = _run(script, store, source, fixture_key="checkout")
    captured = capsys.readouterr().out

    assert first.error_code is None
    assert first.status == "running"
    assert first.steps["modules"].status == "succeeded"
    assert first.steps["modules"].output["content"] == catalog
    assert first.steps["modules"].token_usage == 3
    assert first.token_usage == 3
    assert store.saves[0].status == "running"
    assert store.saves[0].output == {}
    assert store.saves[-1].status == "succeeded"
    assert store.saves[-1].output["content"] == catalog
    assert store.saves[-1].input_hash == first.steps["modules"].input_hash
    assert first.steps["modules"].started_at == datetime(2026, 12, 17, 10, 0, tzinfo=UTC)
    assert first.steps["modules"].finished_at == datetime(2026, 12, 17, 10, 0, 1, tzinfo=UTC)
    sent = _body(script.requests[0])
    assert sent["response_format"]["json_schema"]["name"] == "modules"
    assert sent["response_format"]["json_schema"]["schema"] == load_modules_schema()
    assert script.requests[0].headers["x-daas-model-role"] == "ANALYSIS"
    assert script.requests[0].headers["x-daas-fixture-key"] == "checkout"
    assert SUMMARY not in captured
    assert MARKER not in captured
    assert SECRET not in captured
    assert "modules_saved" in captured
    assert '"module_count": 2' in captured

    restarted = _job(token_usage=0)
    second_script = Script([])
    second = _run(second_script, store, source, job=restarted)
    assert second_script.requests == []
    assert second.steps["modules"] is first.steps["modules"]
    assert len(second.steps["modules"].calls) == 1
    assert second.steps["modules"].status == "succeeded"
    assert second.steps["modules"].output["content"] == catalog
    assert second.steps["modules"].input_hash == first.steps["modules"].input_hash
    assert second.token_usage == 0
    assert len(store.saves) == 2


def test_empty_catalog_is_valid_and_counts_zero(capsys: pytest.CaptureFixture[str]) -> None:
    script = Script([_chat({"modules": []})])
    result = _run(script, MemorySteps())
    captured = capsys.readouterr().out
    assert result.steps["modules"].status == "succeeded"
    assert result.steps["modules"].output["content"] == {"modules": []}
    assert '"module_count": 0' in captured


def test_invalid_schema_does_not_accept_catalog(capsys: pytest.CaptureFixture[str]) -> None:
    broken = {"modules": [{"name": "api"}]}
    script = Script([_chat(broken), _chat(broken)])
    store = MemorySteps()
    result = _run(script, store)
    captured = capsys.readouterr().out

    assert result.error_code == "LLM_SCHEMA"
    assert result.status == "failed"
    assert result.attempt == 1
    assert result.exchange == "daas.dlx"
    assert result.routing_key == "dlq.job"
    assert result.steps["modules"].status == "failed"
    assert result.steps["modules"].output == {}
    assert store.saves[-1].status == "failed"
    assert store.saves[-1].error_code == "LLM_SCHEMA"
    assert [request.headers["x-daas-model-role"] for request in script.requests] == [
        "ANALYSIS",
        "FALLBACK",
    ]
    assert "modules_saved" not in captured


def test_auth_failure_does_not_call_fallback() -> None:
    script = Script([_error(401), _chat(_catalog())])
    result = _run(script, MemorySteps())
    assert result.error_code == "LLM_AUTH"
    assert result.status == "failed"
    assert result.attempt == 1
    assert [request.headers["x-daas-model-role"] for request in script.requests] == ["ANALYSIS"]
    assert "modules" in result.steps
    assert result.steps["modules"].status == "failed"


def test_transport_retry_then_stores_catalog() -> None:
    slept: list[float] = []
    script = Script([_error(429), _chat(_catalog())])
    result = _run(script, MemorySteps(), retries="1", sleep=slept.append)
    assert [request.headers["x-daas-model-role"] for request in script.requests] == [
        "ANALYSIS",
        "ANALYSIS",
    ]
    assert slept == [1.0]
    assert result.error_code is None
    assert result.steps["modules"].status == "succeeded"
    assert result.steps["modules"].output["content"]["modules"][0]["path"] == "api"
    assert len(result.steps["modules"].calls) == 2


def test_transport_exhausted_queues_job_without_catalog() -> None:
    script = Script([_error(429), _error(429)])
    store = MemorySteps()
    result = _run(script, store)
    assert result.error_code == "LLM_TRANSPORT"
    assert result.status == "queued"
    assert result.attempt == 2
    assert result.exchange == "daas.retry"
    assert result.routing_key == "job.init"
    assert result.sse_event == "job.queued"
    assert store.saves[-1].status == "failed"
    assert store.saves[-1].output == {}
    assert store.rows["modules"].output == {}


def test_token_budget_does_not_call_model(capsys: pytest.CaptureFixture[str]) -> None:
    script = Script([_chat(_catalog())])
    store = MemorySteps()
    result = _run(script, store, job=_job(token_usage=1_000_000))
    captured = capsys.readouterr().out
    assert result.error_code == "TOKEN_BUDGET_EXCEEDED"
    assert result.status == "failed"
    assert result.attempt == 1
    assert script.requests == []
    assert store.saves == []
    assert "modules" not in result.steps
    assert "modules_saved" not in captured


def test_step_ceiling_rejects_catalog(capsys: pytest.CaptureFixture[str]) -> None:
    script = Script([_chat(_catalog())])
    result = _run(script, MemorySteps(), ceiling="2")
    captured = capsys.readouterr().out
    assert result.error_code == "STEP_TOKEN_CEILING"
    assert result.status == "failed"
    assert result.attempt == 1
    assert result.steps["modules"].status == "failed"
    assert result.token_usage == 0
    assert len(script.requests) == 1
    assert "modules_saved" not in captured


def test_exact_modules_ceiling_succeeds() -> None:
    result = _run(Script([_chat(_catalog())]), MemorySteps(), ceiling="3")
    assert result.steps["modules"].status == "succeeded"
    assert result.steps["modules"].token_usage == 3
    assert result.error_code is None


def test_checkpoint_with_same_hash_skips_llm() -> None:
    source = _source()
    script = Script([])
    client = _client(script)
    messages = build_modules_messages(
        source, token_ceiling=client.settings.step_token_ceiling_modules
    )
    digest = canonical_input_hash(
        commit_sha=source.commit_sha, schema_name="modules", messages=messages
    )
    catalog = _catalog()
    store = MemorySteps(
        {
            "modules": StepCheckpoint(
                step_code="modules",
                status="succeeded",
                output={"usage_estimated": False, "content": catalog, "tokens": 3},
                token_usage=3,
                calls=(),
                input_hash=digest,
            )
        }
    )
    result = execute_modules(_job(), client, store, source, clock=Clock())
    assert script.requests == []
    assert result.steps["modules"].calls == ()
    assert result.steps["modules"].output["content"] == catalog
    assert result.token_usage == 0
    assert store.saves == []


def test_invalid_checkpoint_content_is_rejected_without_llm(
    capsys: pytest.CaptureFixture[str],
) -> None:
    source = _source()
    messages = build_modules_messages(source, token_ceiling=120000)
    digest = canonical_input_hash(
        commit_sha=source.commit_sha, schema_name="modules", messages=messages
    )
    saved = StepCheckpoint(
        step_code="modules",
        status="succeeded",
        output={"usage_estimated": False, "content": {"name": "api"}, "tokens": 3},
        token_usage=3,
        calls=(),
        input_hash=digest,
    )
    store = MemorySteps({"modules": saved})
    result = _run(Script([]), store, source)
    captured = capsys.readouterr().out
    assert result.error_code is None
    assert result.steps["modules"].status == "succeeded"
    assert store.saves == []
    assert store.rows["modules"] is saved
    assert "modules_rejected" in captured
    assert "modules_saved" not in captured


def test_other_commit_invalidates_checkpoint_and_replaces_catalog() -> None:
    source = _source()
    messages = build_modules_messages(source, token_ceiling=120000)
    digest = canonical_input_hash(
        commit_sha=source.commit_sha, schema_name="modules", messages=messages
    )
    store = MemorySteps(
        {
            "modules": StepCheckpoint(
                step_code="modules",
                status="succeeded",
                output={"usage_estimated": False, "content": _catalog(), "tokens": 3},
                token_usage=3,
                calls=(),
                input_hash=digest,
            )
        }
    )
    fresh_catalog = _catalog(
        modules=[
            {
                "name": "billing",
                "path": "billing",
                "summary_ru": "Счета.",
                "depends_on": [],
            }
        ]
    )
    script = Script([_chat(fresh_catalog)])
    result = _run(script, store, _source(commit_sha=OTHER_COMMIT))
    assert len(script.requests) == 1
    assert result.steps["modules"].output["content"] == fresh_catalog
    assert result.steps["modules"].input_hash != digest
    assert store.rows["modules"].output["content"] == fresh_catalog


def test_changed_project_map_or_directories_call_model_again() -> None:
    source = _source()
    messages = build_modules_messages(source, token_ceiling=120000)
    digest = canonical_input_hash(
        commit_sha=source.commit_sha, schema_name="modules", messages=messages
    )
    saved = StepCheckpoint(
        step_code="modules",
        status="succeeded",
        output={"usage_estimated": False, "content": _catalog(), "tokens": 3},
        token_usage=3,
        calls=(),
        input_hash=digest,
    )
    changed_map = _project_map()
    changed_map["name"] = "other"
    for fresh in (
        _source(project_map=changed_map),
        _source(directories=("api",)),
    ):
        store = MemorySteps({"modules": saved})
        script = Script([_chat(_catalog())])
        _run(script, store, fresh)
        assert len(script.requests) == 1


def test_previous_project_map_checkpoint_stays() -> None:
    previous = StepCheckpoint(
        step_code="project_map",
        status="succeeded",
        output={"content": {"name": "keep"}},
        token_usage=4,
        calls=(),
        input_hash="abc",
    )
    store = MemorySteps({"project_map": previous})
    result = _run(Script([_chat(_catalog())]), store)
    assert store.rows["project_map"] is previous
    assert result.steps["project_map"].output["content"]["name"] == "keep"
    assert [item.step_code for item in store.saves] == ["modules", "modules"]


def test_user_message_carries_schema_ceiling_and_input() -> None:
    source = _source()
    messages = build_modules_messages(source, token_ceiling=12345)
    assert messages[0].role == "system"
    assert messages[0].content.startswith("Ты аналитик сервиса Documentation as a Service.")
    assert "Системный промпт" not in messages[0].content
    assert messages[1].role == "user"
    payload = json.loads(messages[1].content)
    assert set(payload) == {"schema", "token_ceiling", "input"}
    assert payload["schema"] == "modules"
    assert payload["token_ceiling"] == 12345
    assert payload["input"] == {
        "commit_sha": COMMIT,
        "directories": ["api", "api/http", "store", "tests"],
        "project_map": _project_map(),
        "repo_path": "",
    }


def test_execute_puts_env_ceiling_into_user_message() -> None:
    script = Script([_chat(_catalog())])
    _run(script, MemorySteps(), ceiling="12345")
    payload = json.loads(_body(script.requests[0])["messages"][1]["content"])
    assert payload["token_ceiling"] == 12345
    assert payload["schema"] == "modules"


def test_collect_lists_two_levels_and_skips_git_symlink_and_files(tmp_path: Path) -> None:
    root = tmp_path / "repo"
    (root / "api" / "http" / "v2").mkdir(parents=True)
    (root / "api" / "http" / "server.go").write_text("package http\n", encoding="utf-8")
    (root / "api" / ".git").mkdir()
    (root / "store").mkdir()
    (root / "store" / "db.go").write_text("package store\n", encoding="utf-8")
    (root / "tests").mkdir()
    (root / "tests" / "api_test.go").write_text("package tests\n", encoding="utf-8")
    (root / ".github" / "workflows").mkdir(parents=True)
    (root / "README.md").write_text("readme\n", encoding="utf-8")
    git_dir = root / ".git"
    git_dir.mkdir()
    (git_dir / "config").write_text("secret-git\n", encoding="utf-8")
    outside = tmp_path / "outside"
    (outside / "secret-dir").mkdir(parents=True)
    (root / "linked").symlink_to(outside)
    (root / "alias").symlink_to(root / "api")

    collected = collect_modules_input(
        root,
        repo_path="",
        commit_sha=COMMIT,
        project_map=_project_map(),
    )
    assert collected.directories == (
        ".github",
        ".github/workflows",
        "api",
        "api/http",
        "store",
        "tests",
    )
    assert collected.commit_sha == COMMIT
    assert collected.repo_path == ""
    assert collected.project_map["description_ru"] == MARKER
    assert "secret-git" not in " ".join(collected.directories)
    assert "v2" not in " ".join(collected.directories)


def test_collect_uses_repo_path_and_rejects_escape(tmp_path: Path) -> None:
    checkout = tmp_path / "clone"
    service = checkout / "services" / "checkout"
    (service / "api" / "http").mkdir(parents=True)
    (checkout / "other").mkdir()
    (checkout / "README.md").write_text("корень\n", encoding="utf-8")
    collected = collect_modules_input(
        checkout,
        repo_path="services/checkout",
        commit_sha=COMMIT,
        project_map=_project_map(),
    )
    assert collected.directories == ("api", "api/http")
    assert collected.repo_path == "services/checkout"
    with pytest.raises(ValueError, match="выходит за каталог"):
        collect_modules_input(
            checkout,
            repo_path="../secret",
            commit_sha=COMMIT,
            project_map=_project_map(),
        )
    with pytest.raises(ValueError, match="выходит за каталог"):
        collect_modules_input(
            checkout,
            repo_path="services\\checkout",
            commit_sha=COMMIT,
            project_map=_project_map(),
        )
    with pytest.raises(ValueError, match="не найден"):
        collect_modules_input(
            checkout,
            repo_path="missing",
            commit_sha=COMMIT,
            project_map=_project_map(),
        )
    outside = tmp_path / "outside"
    outside.mkdir()
    (checkout / "linked").symlink_to(outside, target_is_directory=True)
    with pytest.raises(ValueError, match="выходит за каталог"):
        collect_modules_input(
            checkout,
            repo_path="linked",
            commit_sha=COMMIT,
            project_map=_project_map(),
        )
