"""Шаг modules: JSON каталогов в чекпоинте, без отдельной таблицы."""

from __future__ import annotations

import json
from collections.abc import Callable, Mapping, Sequence
from datetime import datetime
from pathlib import Path
from typing import Any

from jsonschema import Draft202012Validator

from daas_analyzer.domain.models import JobCheckpoint
from daas_analyzer.llm.client import ChatMessage, LlmClient
from daas_analyzer.log import get_logger
from daas_analyzer.pipelines.init import StepPlan, StepStore, resume_init_steps

_SCHEMA_PATH = Path(__file__).with_name("modules.schema.json")
_SYSTEM_PROMPT_PATH = Path(__file__).resolve().parents[2] / "prompts" / "system.md"


class ModulesInput:
    """Вход user: sha, карта проекта и каталоги первого и второго уровня."""

    def __init__(
        self,
        *,
        repo_path: str,
        commit_sha: str,
        project_map: Mapping[str, Any],
        directories: Sequence[str],
    ) -> None:
        self.repo_path = repo_path
        self.commit_sha = commit_sha
        self.project_map = json.loads(json.dumps(dict(project_map), ensure_ascii=False))
        self.directories = tuple(directories)


def load_modules_schema() -> dict[str, Any]:
    """Схема modules из контракта. Файл совпадает со спекой."""

    loaded = json.loads(_SCHEMA_PATH.read_text(encoding="utf-8"))
    if not isinstance(loaded, dict):
        raise ValueError("Схема modules не объект")
    return loaded


def collect_modules_input(
    checkout: Path,
    *,
    repo_path: str,
    commit_sha: str,
    project_map: Mapping[str, Any],
) -> ModulesInput:
    """Собирает каталоги первого и второго уровня внутри repo_path."""

    root = _service_root(checkout, repo_path)
    if not root.is_dir():
        raise ValueError("Каталог репозитория не найден")
    return ModulesInput(
        repo_path=repo_path,
        commit_sha=commit_sha,
        project_map=project_map,
        directories=_directories(root),
    )


def build_modules_messages(
    source: ModulesInput,
    *,
    token_ceiling: int,
) -> tuple[ChatMessage, ...]:
    """System из system.md и user с именем схемы, потолком и JSON входа."""

    payload = {
        "schema": "modules",
        "token_ceiling": token_ceiling,
        "input": {
            "repo_path": source.repo_path,
            "commit_sha": source.commit_sha,
            "project_map": source.project_map,
            "directories": list(source.directories),
        },
    }
    user = json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return (ChatMessage("system", _system_prompt()), ChatMessage("user", user))


def execute_modules(
    job: JobCheckpoint,
    client: LlmClient,
    steps: StepStore,
    source: ModulesInput,
    *,
    routing_key: str = "job.init",
    clock: Callable[[], datetime] | None = None,
    fixture_key: str = "",
) -> JobCheckpoint:
    """Вызывает модель или берёт чекпоинт. Каталог остаётся JSON в job_step."""

    ceiling = client.settings.step_token_ceiling_modules
    messages = build_modules_messages(source, token_ceiling=ceiling)
    plan = StepPlan(
        step_code="modules",
        schema_name="modules",
        role="analysis",
        messages=messages,
        schema=load_modules_schema(),
        commit_sha=source.commit_sha,
        fixture_key=fixture_key,
    )
    result = resume_init_steps(
        job,
        client,
        (plan,),
        steps,
        routing_key=routing_key,
        clock=clock,
    )
    _accept_catalog(result)
    return result


def _accept_catalog(job: JobCheckpoint) -> None:
    step = job.steps.get("modules")
    if step is None or step.status != "succeeded":
        return
    content = step.output.get("content")
    if not isinstance(content, Mapping) or not _valid(content):
        get_logger().warning(
            "Каталог модулей не принят",
            event_type="modules_rejected",
            step="modules",
            job_id=job.job_id,
            service_id=job.service_id,
            schema="modules",
        )
        return
    raw = content.get("modules")
    module_count = len(raw) if isinstance(raw, list) else 0
    get_logger().info(
        "Каталог модулей записан",
        event_type="modules_saved",
        step="modules",
        job_id=job.job_id,
        service_id=job.service_id,
        schema="modules",
        module_count=module_count,
    )


def _valid(content: Mapping[str, Any]) -> bool:
    return bool(Draft202012Validator(load_modules_schema()).is_valid(content))


def _system_prompt() -> str:
    raw = _SYSTEM_PROMPT_PATH.read_text(encoding="utf-8")
    marker = "```text\n"
    start = raw.index(marker) + len(marker)
    end = raw.index("\n```", start)
    return raw[start:end]


def _service_root(checkout: Path, repo_path: str) -> Path:
    if repo_path == "":
        return checkout
    parts = Path(repo_path).parts
    if repo_path.startswith(("/", "\\")) or "\\" in repo_path or ".." in parts:
        raise ValueError("Путь репозитория выходит за каталог клона")
    root = checkout.joinpath(*parts)
    if not _inside(checkout, root):
        raise ValueError("Путь репозитория выходит за каталог клона")
    return root


def _directories(root: Path) -> tuple[str, ...]:
    found: list[str] = []
    for child in _child_dirs(root):
        found.append(child.relative_to(root).as_posix())
        for nested in _child_dirs(child):
            found.append(nested.relative_to(root).as_posix())
    found.sort()
    return tuple(found)


def _child_dirs(parent: Path) -> list[Path]:
    found: list[Path] = []
    for path in parent.iterdir():
        if path.name == ".git" or path.is_symlink():
            continue
        if path.is_dir():
            found.append(path)
    return found


def _inside(root: Path, path: Path) -> bool:
    try:
        path.resolve().relative_to(root.resolve())
    except ValueError:
        return False
    return True
