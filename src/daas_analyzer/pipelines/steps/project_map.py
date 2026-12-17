"""Шаг project_map: стек и описание, если описание сервиса было пустым."""

from __future__ import annotations

import json
import os
from collections.abc import Callable, Mapping, Sequence
from datetime import datetime
from pathlib import Path
from typing import Any, Protocol

from jsonschema import Draft202012Validator

from daas_analyzer.domain.models import JobCheckpoint, StackComponent
from daas_analyzer.llm.client import ChatMessage, LlmClient
from daas_analyzer.llm.step import execute_step
from daas_analyzer.log import get_logger
from daas_analyzer.pipelines.init import StepPlan, StepStore, resume_init_steps

_TREE_LIMIT = 400
_README_LINE_LIMIT = 200
_SCHEMA_PATH = Path(__file__).with_name("project_map.schema.json")
_SYSTEM_PROMPT_PATH = Path(__file__).resolve().parents[2] / "prompts" / "system.md"


class ProjectMapPassport(Protocol):
    """Чтение описания и запись стека. SQL здесь нет."""

    def description(self, service_id: str) -> str: ...

    def apply(
        self,
        service_id: str,
        *,
        description: str | None,
        stack: Sequence[StackComponent],
    ) -> None: ...


class ProjectMapInput:
    """Вход user для шага. Дерево уже обрезано, README уже обрезан."""

    def __init__(
        self,
        *,
        repo_url: str,
        repo_path: str,
        target_branch: str,
        commit_sha: str,
        tree: tuple[str, ...],
        readmes: str,
    ) -> None:
        self.repo_url = repo_url
        self.repo_path = repo_path
        self.target_branch = target_branch
        self.commit_sha = commit_sha
        self.tree = tree
        self.readmes = readmes


def load_project_map_schema() -> dict[str, Any]:
    """Схема project_map из контракта. Файл совпадает со спекой."""

    loaded = json.loads(_SCHEMA_PATH.read_text(encoding="utf-8"))
    if not isinstance(loaded, dict):
        raise ValueError("Схема project_map не объект")
    return loaded


def collect_project_map_input(
    checkout: Path,
    *,
    repo_url: str,
    repo_path: str,
    target_branch: str,
    commit_sha: str,
) -> ProjectMapInput:
    """Собирает дерево до 400 путей и README до 200 строк."""

    root = _service_root(checkout, repo_path)
    if not root.is_dir():
        raise ValueError("Каталог репозитория не найден")
    return ProjectMapInput(
        repo_url=repo_url,
        repo_path=repo_path,
        target_branch=target_branch,
        commit_sha=commit_sha,
        tree=_tree(root),
        readmes=_readmes(root),
    )


def build_project_map_messages(
    source: ProjectMapInput,
    *,
    token_ceiling: int,
) -> tuple[ChatMessage, ...]:
    """System из system.md и user с именем схемы, потолком и JSON входа."""

    payload = {
        "schema": "project_map",
        "token_ceiling": token_ceiling,
        "input": {
            "repo_url": source.repo_url,
            "repo_path": source.repo_path,
            "target_branch": source.target_branch,
            "commit_sha": source.commit_sha,
            "tree": list(source.tree),
            "readmes": source.readmes,
        },
    }
    user = json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return (ChatMessage("system", _system_prompt()), ChatMessage("user", user))


def execute_project_map(
    job: JobCheckpoint,
    client: LlmClient,
    steps: StepStore,
    passport: ProjectMapPassport,
    source: ProjectMapInput,
    *,
    routing_key: str = "job.init",
    clock: Callable[[], datetime] | None = None,
    fixture_key: str = "",
) -> JobCheckpoint:
    """Вызывает модель или берёт чекпоинт, затем пишет стек и пустое описание."""

    ceiling = client.settings.step_token_ceiling_project_map
    messages = build_project_map_messages(source, token_ceiling=ceiling)
    plan = StepPlan(
        step_code="project_map",
        schema_name="project_map",
        role="analysis",
        messages=messages,
        schema=load_project_map_schema(),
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
    _write_passport(result, passport)
    return result


def run_project_map(
    job: JobCheckpoint,
    client: LlmClient,
    messages: Sequence[ChatMessage],
    schema: Mapping[str, Any],
    *,
    fixture_key: str = "",
    schema_name: str = "project_map",
    routing_key: str = "job.init",
) -> JobCheckpoint:
    """Один вызов схемы без записи паспорта. Предыдущие succeeded шаги не трогает."""

    return execute_step(
        job,
        client,
        step_code="project_map",
        role="analysis",
        messages=messages,
        schema=schema,
        schema_name=schema_name,
        fixture_key=fixture_key,
        routing_key=routing_key,
    )


def _write_passport(job: JobCheckpoint, passport: ProjectMapPassport) -> None:
    step = job.steps.get("project_map")
    if step is None or step.status != "succeeded":
        return
    parsed = _parse_document(step.output.get("content"))
    if parsed is None:
        get_logger().warning(
            "Карта проекта не записана",
            event_type="project_map_rejected",
            step="project_map",
            job_id=job.job_id,
            service_id=job.service_id,
            schema="project_map",
        )
        return
    description, stack = parsed
    current = passport.description(job.service_id)
    stored: str | None = description if _blank(current) else None
    passport.apply(job.service_id, description=stored, stack=stack)
    get_logger().info(
        "Карта проекта записана",
        event_type="project_map_saved",
        step="project_map",
        job_id=job.job_id,
        service_id=job.service_id,
        schema="project_map",
        description_updated=stored is not None,
        stack_count=len(stack),
    )


def _parse_document(content: object) -> tuple[str, tuple[StackComponent, ...]] | None:
    if not isinstance(content, Mapping):
        return None
    if not Draft202012Validator(load_project_map_schema()).is_valid(content):
        return None
    description = content.get("description_ru")
    if not isinstance(description, str) or _blank(description):
        return None
    return description, _stack(content.get("stack"))


def _stack(raw: object) -> tuple[StackComponent, ...]:
    if not isinstance(raw, list):
        return ()
    seen: set[str] = set()
    items: list[StackComponent] = []
    for item in raw:
        if not isinstance(item, Mapping):
            continue
        name = item.get("name")
        version = item.get("version")
        if not isinstance(name, str) or not isinstance(version, str) or name in seen:
            continue
        seen.add(name)
        items.append(StackComponent(name=name, version=version))
    return tuple(items)


def _blank(value: str) -> bool:
    return value.strip() == ""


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
    return checkout.joinpath(*parts)


def _tree(root: Path) -> tuple[str, ...]:
    found: list[str] = []
    for dirpath, dirnames, filenames in os.walk(root):
        dirnames[:] = [name for name in dirnames if name != ".git"]
        for name in filenames:
            path = Path(dirpath) / name
            if path.is_symlink() and not _inside(root, path):
                continue
            if not path.is_file():
                continue
            found.append(path.relative_to(root).as_posix())
    found.sort()
    return tuple(found[:_TREE_LIMIT])


def _readmes(root: Path) -> str:
    chosen: list[Path] = []
    for path in sorted(root.iterdir(), key=lambda item: item.name):
        if not path.name.lower().startswith("readme"):
            continue
        if path.is_symlink() and not _inside(root, path):
            continue
        if not path.is_file():
            continue
        chosen.append(path)
    lines: list[str] = []
    for path in chosen:
        text = path.read_text(encoding="utf-8", errors="replace")
        for line in text.splitlines():
            if len(lines) >= _README_LINE_LIMIT:
                return "\n".join(lines)
            lines.append(line)
    return "\n".join(lines)


def _inside(root: Path, path: Path) -> bool:
    try:
        path.resolve().relative_to(root.resolve())
    except ValueError:
        return False
    return True
