"""Шаг project_map: пустое описание и стек, ручное описание, схема и чекпоинт."""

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
from daas_analyzer.domain.models import JobCheckpoint, StackComponent, StepCheckpoint
from daas_analyzer.llm.client import LlmClient
from daas_analyzer.llm.step import canonical_input_hash
from daas_analyzer.log import configure_logging
from daas_analyzer.pipelines.steps.project_map import (
    ProjectMapInput,
    build_project_map_messages,
    collect_project_map_input,
    execute_project_map,
    load_project_map_schema,
)

JOB_ID = "00000000-0000-4000-8000-000000000711"
SERVICE_ID = "00000000-0000-4000-8000-000000000712"
COMMIT = "a" * 40
OTHER_COMMIT = "b" * 40
SECRET = "super-secret-llm-key"
MARKER = "PROMPT-MARKER-НЕ-ЛОГ"
DESCRIPTION = "УникальноеОписаниеСервиса42"
MANUAL = "Описание заполнено вручную."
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


class MemoryPassport:
    """Паспорт в памяти. Правило пустого описания применяет use case."""

    def __init__(self, description: str = "", stack: Sequence[StackComponent] = ()) -> None:
        self.description_text = description
        self.stack = tuple(stack)
        self.applies = 0

    def description(self, service_id: str) -> str:
        assert service_id == SERVICE_ID
        return self.description_text

    def apply(
        self,
        service_id: str,
        *,
        description: str | None,
        stack: Sequence[StackComponent],
    ) -> None:
        assert service_id == SERVICE_ID
        self.applies += 1
        if description is not None:
            self.description_text = description
        self.stack = tuple(stack)


class Clock:
    def __init__(self) -> None:
        self.moment = datetime(2026, 12, 17, 8, 0, tzinfo=UTC)

    def __call__(self) -> datetime:
        current = self.moment
        self.moment = current + timedelta(seconds=1)
        return current


def _client(script: Script, *, ceiling: str = "80000") -> LlmClient:
    settings = load_settings(
        {
            "DAAS_ANALYZER_DATABASE_URL": (
                "postgres://daas_analyzer:change-me@postgres:5432/daas?sslmode=disable"
            ),
            "DAAS_RABBITMQ_URL": "amqp://daas:change-me@rabbitmq:5672/",
            "DAAS_LLM_PROVIDER": "mock",
            "DAAS_LLM_API_KEY": SECRET,
            "DAAS_LLM_MAX_RETRIES": "0",
            "DAAS_STEP_TOKEN_CEILING_PROJECT_MAP": ceiling,
        }
    )
    return LlmClient(
        settings,
        transport=httpx.MockTransport(script),
        rng=lambda: 0.0,
        sleep=lambda _seconds: None,
    )


def _chat(content: str) -> httpx.Response:
    return httpx.Response(
        200,
        json={
            "id": "chatcmpl-test",
            "object": "chat.completion",
            "choices": [
                {
                    "index": 0,
                    "message": {"role": "assistant", "content": content},
                    "finish_reason": "stop",
                }
            ],
            "usage": {"prompt_tokens": 1, "completion_tokens": 2, "total_tokens": 3},
        },
    )


def _map(**overrides: Any) -> dict[str, Any]:
    document: dict[str, Any] = {
        "name": "checkout",
        "description_ru": DESCRIPTION,
        "languages": ["go"],
        "stack": [
            {"name": "go", "version": "1.23"},
            {"name": "go", "version": "1.22"},
        ],
        "entrypoints": ["cmd/checkout/main.go"],
        "unparsed_files": ["assets/logo.svg"],
    }
    document.update(overrides)
    return document


def _source(**overrides: Any) -> ProjectMapInput:
    payload = ProjectMapInput(
        repo_url="https://example.test/checkout",
        repo_path="",
        target_branch="main",
        commit_sha=COMMIT,
        tree=("README.md", "cmd/checkout/main.go", "go.mod"),
        readmes=f"# checkout\n{MARKER}\n",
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
    passport: MemoryPassport,
    source: ProjectMapInput | None = None,
    store: MemorySteps | None = None,
    *,
    ceiling: str = "80000",
    job: JobCheckpoint | None = None,
) -> JobCheckpoint:
    return execute_project_map(
        job or _job(),
        _client(script, ceiling=ceiling),
        store or MemorySteps(),
        passport,
        source or _source(),
        clock=Clock(),
    )


def _body(request: httpx.Request) -> dict[str, Any]:
    payload = json.loads(request.content.decode("utf-8"))
    assert isinstance(payload, dict)
    return payload


def test_schema_accepts_fixture_and_rejects_incomplete_object() -> None:
    schema = load_project_map_schema()
    example = json.loads((ROOT / "testdata/project_map.json").read_text(encoding="utf-8"))
    Draft202012Validator(schema).validate(example)
    errors = list(Draft202012Validator(schema).iter_errors({"name": "checkout"}))
    assert errors
    assert schema["additionalProperties"] is False
    assert "description_ru" in schema["required"]


def test_ac_analyzer_037_empty_description_and_stack_are_written(
    capsys: pytest.CaptureFixture[str],
) -> None:
    script = Script([_chat(json.dumps(_map(), ensure_ascii=False))])
    passport = MemoryPassport(description="", stack=(StackComponent("java", "17"),))
    result = _run(script, passport)
    captured = capsys.readouterr().out

    assert result.steps["project_map"].status == "succeeded"
    assert result.error_code is None
    assert passport.applies == 1
    assert passport.description_text == DESCRIPTION
    assert passport.stack == (StackComponent("go", "1.23"),)
    sent = _body(script.requests[0])
    assert sent["response_format"]["json_schema"]["name"] == "project_map"
    assert sent["response_format"]["json_schema"]["schema"] == load_project_map_schema()
    assert script.requests[0].headers["x-daas-model-role"] == "ANALYSIS"
    assert MARKER not in captured
    assert SECRET not in captured
    assert DESCRIPTION not in captured
    assert "project_map_saved" in captured


def test_manual_description_is_kept_verbatim_and_stack_is_replaced() -> None:
    manual = " Ручное описание "
    script = Script([_chat(json.dumps(_map(), ensure_ascii=False))])
    passport = MemoryPassport(description=manual, stack=(StackComponent("java", "17"),))
    result = _run(script, passport)

    assert result.steps["project_map"].status == "succeeded"
    assert passport.description_text == manual
    assert passport.stack == (StackComponent("go", "1.23"),)
    assert passport.applies == 1


def test_whitespace_description_is_replaced() -> None:
    script = Script([_chat(json.dumps(_map(), ensure_ascii=False))])
    passport = MemoryPassport(description=" \n\t ")
    _run(script, passport)
    assert passport.description_text == DESCRIPTION
    assert passport.stack == (StackComponent("go", "1.23"),)


def test_invalid_schema_does_not_write_description_or_stack() -> None:
    broken = json.dumps({"name": "checkout"}, ensure_ascii=False)
    script = Script([_chat(broken), _chat(broken)])
    passport = MemoryPassport(description="", stack=(StackComponent("java", "17"),))
    result = _run(script, passport)

    assert result.error_code == "LLM_SCHEMA"
    assert result.status == "failed"
    assert result.attempt == 1
    assert result.steps["project_map"].status == "failed"
    assert passport.applies == 0
    assert passport.description_text == ""
    assert passport.stack == (StackComponent("java", "17"),)
    assert [request.headers["x-daas-model-role"] for request in script.requests] == [
        "ANALYSIS",
        "FALLBACK",
    ]


def test_token_budget_does_not_write_passport() -> None:
    script = Script([])
    passport = MemoryPassport()
    result = _run(script, passport, job=_job(token_usage=1_000_000))
    assert result.error_code == "TOKEN_BUDGET_EXCEEDED"
    assert script.requests == []
    assert passport.applies == 0


def test_checkpoint_fills_empty_description_without_llm() -> None:
    source = _source()
    script = Script([])
    client = _client(script)
    messages = build_project_map_messages(
        source, token_ceiling=client.settings.step_token_ceiling_project_map
    )
    digest = canonical_input_hash(
        commit_sha=source.commit_sha, schema_name="project_map", messages=messages
    )
    store = MemorySteps(
        {
            "project_map": StepCheckpoint(
                step_code="project_map",
                status="succeeded",
                output={"usage_estimated": False, "content": _map(), "tokens": 3},
                token_usage=3,
                calls=(),
                input_hash=digest,
            )
        }
    )
    passport = MemoryPassport(description="", stack=(StackComponent("java", "17"),))
    result = execute_project_map(_job(), client, store, passport, source, clock=Clock())
    assert script.requests == []
    assert result.steps["project_map"].calls == ()
    assert passport.description_text == DESCRIPTION
    assert passport.stack == (StackComponent("go", "1.23"),)
    assert store.saves == []


def test_checkpoint_keeps_manual_description_and_skips_llm() -> None:
    source = _source()
    ceiling = 80000
    messages = build_project_map_messages(source, token_ceiling=ceiling)
    digest = canonical_input_hash(
        commit_sha=source.commit_sha, schema_name="project_map", messages=messages
    )
    store = MemorySteps(
        {
            "project_map": StepCheckpoint(
                step_code="project_map",
                status="succeeded",
                output={"usage_estimated": False, "content": _map(), "tokens": 3},
                token_usage=3,
                calls=(),
                input_hash=digest,
            )
        }
    )
    script = Script([])
    passport = MemoryPassport(description=MANUAL, stack=(StackComponent("java", "17"),))
    result = _run(script, passport, source, store)
    assert script.requests == []
    assert result.steps["project_map"].status == "succeeded"
    assert passport.description_text == MANUAL
    assert passport.stack == (StackComponent("go", "1.23"),)


def test_invalid_checkpoint_content_does_not_write_passport() -> None:
    source = _source()
    script = Script([])
    client = _client(script)
    messages = build_project_map_messages(source, token_ceiling=80000)
    digest = canonical_input_hash(
        commit_sha=source.commit_sha, schema_name="project_map", messages=messages
    )
    store = MemorySteps(
        {
            "project_map": StepCheckpoint(
                step_code="project_map",
                status="succeeded",
                output={
                    "usage_estimated": False,
                    "content": {"name": "checkout"},
                    "tokens": 3,
                },
                token_usage=3,
                calls=(),
                input_hash=digest,
            )
        }
    )
    passport = MemoryPassport(stack=(StackComponent("java", "17"),))
    result = execute_project_map(_job(), client, store, passport, source, clock=Clock())
    assert script.requests == []
    assert result.error_code is None
    assert passport.applies == 0
    assert passport.description_text == ""
    assert passport.stack == (StackComponent("java", "17"),)


def test_other_commit_invalidates_checkpoint_and_calls_llm() -> None:
    source = _source()
    messages = build_project_map_messages(source, token_ceiling=80000)
    digest = canonical_input_hash(
        commit_sha=source.commit_sha, schema_name="project_map", messages=messages
    )
    store = MemorySteps(
        {
            "project_map": StepCheckpoint(
                step_code="project_map",
                status="succeeded",
                output={"usage_estimated": False, "content": _map(), "tokens": 3},
                token_usage=3,
                calls=(),
                input_hash=digest,
            )
        }
    )
    fresh = _source(commit_sha=OTHER_COMMIT)
    script = Script([_chat(json.dumps(_map(description_ru="Новое описание."), ensure_ascii=False))])
    passport = MemoryPassport()
    _run(script, passport, fresh, store)
    assert len(script.requests) == 1
    assert passport.description_text == "Новое описание."


def test_user_message_carries_schema_ceiling_and_input() -> None:
    source = _source()
    messages = build_project_map_messages(source, token_ceiling=12345)
    assert messages[0].role == "system"
    assert messages[0].content.startswith("Ты аналитик сервиса Documentation as a Service.")
    assert "Системный промпт" not in messages[0].content
    assert messages[1].role == "user"
    payload = json.loads(messages[1].content)
    assert payload["schema"] == "project_map"
    assert payload["token_ceiling"] == 12345
    assert payload["input"] == {
        "commit_sha": COMMIT,
        "readmes": source.readmes,
        "repo_path": "",
        "repo_url": "https://example.test/checkout",
        "target_branch": "main",
        "tree": ["README.md", "cmd/checkout/main.go", "go.mod"],
    }


def test_execute_puts_env_ceiling_into_user_message() -> None:
    script = Script([_chat(json.dumps(_map(), ensure_ascii=False))])
    passport = MemoryPassport()
    _run(script, passport, ceiling="12345")
    payload = json.loads(_body(script.requests[0])["messages"][1]["content"])
    assert payload["token_ceiling"] == 12345


def test_collect_limits_tree_and_readme_and_skips_git(tmp_path: Path) -> None:
    root = tmp_path / "repo"
    nested = root / "docs"
    nested.mkdir(parents=True)
    readme = "\n".join(f"line-{index}" for index in range(250))
    (root / "README.md").write_text(readme + "\n", encoding="utf-8")
    (nested / "README.md").write_text("вложенный readme\n", encoding="utf-8")
    git_dir = root / ".git"
    git_dir.mkdir()
    (git_dir / "config").write_text("secret-git\n", encoding="utf-8")
    for index in range(405):
        (root / f"f{index:03d}.txt").write_text("x\n", encoding="utf-8")
    outside = tmp_path / "outside.txt"
    outside.write_text("SECRET-OUTSIDE\n", encoding="utf-8")
    (root / "README.link").symlink_to(outside)

    collected = collect_project_map_input(
        root,
        repo_url="file:///demo/checkout",
        repo_path="",
        target_branch="main",
        commit_sha=COMMIT,
    )
    assert len(collected.tree) == 400
    assert "f400.txt" not in collected.tree
    assert ".git/config" not in collected.tree
    assert "docs/README.md" in collected.tree
    assert "README.link" not in collected.tree
    assert collected.readmes.splitlines() == [f"line-{index}" for index in range(200)]
    assert "вложенный readme" not in collected.readmes
    assert "SECRET-OUTSIDE" not in collected.readmes
    assert "secret-git" not in collected.readmes


def test_collect_uses_repo_path_and_rejects_escape(tmp_path: Path) -> None:
    checkout = tmp_path / "clone"
    service = checkout / "services" / "checkout"
    service.mkdir(parents=True)
    (service / "main.go").write_text("package main\n", encoding="utf-8")
    (checkout / "README.md").write_text("корень\n", encoding="utf-8")
    collected = collect_project_map_input(
        checkout,
        repo_url="https://example.test/mono",
        repo_path="services/checkout",
        target_branch="main",
        commit_sha=COMMIT,
    )
    assert collected.tree == ("main.go",)
    assert collected.readmes == ""
    assert collected.repo_path == "services/checkout"
    with pytest.raises(ValueError, match="выходит за каталог"):
        collect_project_map_input(
            checkout,
            repo_url="https://example.test/mono",
            repo_path="../secret",
            target_branch="main",
            commit_sha=COMMIT,
        )
    with pytest.raises(ValueError, match="не найден"):
        collect_project_map_input(
            checkout,
            repo_url="https://example.test/mono",
            repo_path="missing",
            target_branch="main",
            commit_sha=COMMIT,
        )
