"""Шаг documentation: русские разделы, живые source_ref и чекпоинт."""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Callable, Mapping, Sequence
from datetime import datetime
from pathlib import Path
from typing import Any, Protocol

from jsonschema import Draft202012Validator

from daas_analyzer.domain.errors import (
    AnalyzerError,
    RussianRatio,
    SourceRefMissing,
    apply_failure,
)
from daas_analyzer.domain.models import (
    DocumentationSnapshot,
    JobCheckpoint,
    SectionRecord,
    SourceAnchor,
    StepCheckpoint,
    StoredSection,
)
from daas_analyzer.llm.client import ChatMessage, LlmClient
from daas_analyzer.log import get_logger
from daas_analyzer.pipelines.init import StepPlan, StepStore, resume_init_steps
from daas_analyzer.pipelines.steps.integrations import sanitize_text

_SCHEMA_PATH = Path(__file__).with_name("documentation.schema.json")
_PACKAGE = Path(__file__).resolve().parents[2]
_SYSTEM_PROMPT_PATH = _PACKAGE / "prompts" / "system.md"
_SKILL_PATH = _PACKAGE / "skills" / "russian-docs.md"
_FENCE = re.compile(r"```.*?```", re.DOTALL)
_MAX_BODY = 20000
_MAX_SECTIONS = 12
_MIN_LETTERS = 20
_SOURCES = frozenset({"init", "reanalyze"})


class DocumentationWriter(Protocol):
    """Запись набора разделов. Реализация держит одну транзакцию."""

    def apply(self, snapshot: DocumentationSnapshot) -> None: ...


class SectionWriter(Protocol):
    """Запись одного раздела. Ошибку Mermaid не получает."""

    def save_section(self, section: SectionRecord) -> None: ...


class DocumentationInput:
    """Вход шага: карта, модули, операции, интеграции и README."""

    def __init__(
        self,
        *,
        checkout: Path,
        repo_path: str,
        commit_sha: str,
        project_map: Mapping[str, Any],
        modules: Mapping[str, Any],
        operations: Mapping[str, Any] | Sequence[Any],
        integrations: Mapping[str, Any],
        readme: str,
    ) -> None:
        self.checkout = checkout
        self.repo_path = repo_path
        self.commit_sha = commit_sha
        self.project_map = dict(project_map)
        self.modules = dict(modules)
        self.operations = _copy_operations(operations)
        self.integrations = dict(integrations)
        self.readme = readme


def load_documentation_schema() -> dict[str, Any]:
    """Схема documentation из контракта. Файл совпадает со спекой."""

    loaded = json.loads(_SCHEMA_PATH.read_text(encoding="utf-8"))
    if not isinstance(loaded, dict):
        raise ValueError("Схема documentation не объект")
    return loaded


def collect_documentation_input(
    checkout: Path,
    *,
    repo_path: str,
    commit_sha: str,
    project_map: Mapping[str, Any],
    modules: Mapping[str, Any],
    operations: Mapping[str, Any] | Sequence[Any],
    integrations: Mapping[str, Any],
) -> DocumentationInput:
    """Читает README внутри repo_path. Остальные файлы в промпт не кладёт."""

    root = _service_root(checkout, repo_path)
    if not root.is_dir():
        raise ValueError("Каталог репозитория не найден")
    return DocumentationInput(
        checkout=checkout,
        repo_path=repo_path,
        commit_sha=commit_sha,
        project_map=project_map,
        modules=modules,
        operations=operations,
        integrations=integrations,
        readme=_readme(root),
    )


def build_documentation_messages(
    source: DocumentationInput,
    *,
    token_ceiling: int,
) -> tuple[ChatMessage, ...]:
    """System из system.md и скилла. User несёт схему, потолок и JSON входа."""

    payload = {
        "schema": "documentation",
        "token_ceiling": token_ceiling,
        "input": _clean(
            {
                "commit_sha": source.commit_sha,
                "repo_path": source.repo_path,
                "project_map": source.project_map,
                "modules": source.modules,
                "operations": source.operations,
                "integrations": source.integrations,
                "readme": source.readme,
            }
        ),
    }
    user = json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return (ChatMessage("system", _system_prompt()), ChatMessage("user", user))


def build_documentation_snapshot(
    content: object,
    *,
    schema: Mapping[str, Any],
    checkout: Path,
    repo_path: str,
    service_id: str,
    commit_sha: str,
    source: str,
    delete_missing: bool,
    require_overview: bool,
    limit_sections: bool,
    replace_layout: bool,
) -> DocumentationSnapshot:
    """Проверяет схему, кириллицу и файлы. Писатель ещё не вызывается."""

    if source not in {"init", "update", "reanalyze", "diagnose"}:
        raise ValueError("Источник документации неизвестен")
    document = _as_dict(content, "Ответ документации не объект")
    if not Draft202012Validator(schema).is_valid(document):
        raise AnalyzerError("LLM_SCHEMA", "Ответ модели не прошёл схему")
    raw_sections = document.get("sections")
    if not isinstance(raw_sections, list) or not raw_sections:
        raise AnalyzerError("LLM_SCHEMA", "Ответ не содержит разделов")
    items = [_as_dict(item, "Раздел не объект") for item in raw_sections]
    if limit_sections and len(items) > _MAX_SECTIONS:
        raise AnalyzerError("LLM_SCHEMA", "Разделов больше 12")
    slugs = [_text(item.get("slug"), "Slug раздела пуст") for item in items]
    if len(slugs) != len(set(slugs)):
        raise AnalyzerError("LLM_SCHEMA", "Slug раздела повторяется")
    if require_overview and "overview" not in slugs:
        raise AnalyzerError("LLM_SCHEMA", "В ответе нет раздела overview")
    root = _service_root(checkout, repo_path)
    if not root.is_dir():
        raise ValueError("Каталог репозитория не найден")
    stored = tuple(_section(item, root) for item in items)
    return DocumentationSnapshot(
        service_id=service_id,
        commit_sha=commit_sha,
        source=source,
        sections=stored,
        delete_missing=delete_missing,
        replace_layout=replace_layout,
    )


def execute_documentation(
    job: JobCheckpoint,
    client: LlmClient,
    steps: StepStore,
    writer: DocumentationWriter,
    source: DocumentationInput,
    *,
    change_source: str = "init",
    routing_key: str = "job.init",
    clock: Callable[[], datetime] | None = None,
    fixture_key: str = "",
) -> JobCheckpoint:
    """Вызывает модель или берёт чекпоинт, затем пишет разделы одной пачкой."""

    if change_source not in _SOURCES:
        raise ValueError("Источник документации должен быть init или reanalyze")
    ceiling = client.settings.step_token_ceiling_documentation
    messages = build_documentation_messages(source, token_ceiling=ceiling)
    plan = StepPlan(
        step_code="documentation",
        schema_name="documentation",
        role="analysis",
        messages=messages,
        schema=load_documentation_schema(),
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
    _persist(
        result,
        steps,
        writer,
        source,
        change_source=change_source,
        routing_key=routing_key,
        attempts=client.settings.job_max_attempts,
    )
    return result


def save_documentation_section(
    job: JobCheckpoint,
    writer: SectionWriter,
    *,
    service_id: str,
    slug: str,
    title: str,
    body_md: str,
    commit_sha: str,
    source: str = "init",
) -> JobCheckpoint:
    """Сохраняет body_md как есть. Блок mermaid с ошибкой синтаксиса остаётся."""

    digest = hashlib.sha256(body_md.encode("utf-8")).hexdigest()
    writer.save_section(
        SectionRecord(
            service_id=service_id,
            slug=slug,
            title=title,
            body_md=body_md,
            body_hash=digest,
            commit_sha=commit_sha,
            source=source,
        )
    )
    return job


def _persist(
    job: JobCheckpoint,
    steps: StepStore,
    writer: DocumentationWriter,
    source: DocumentationInput,
    *,
    change_source: str,
    routing_key: str,
    attempts: int,
) -> None:
    step = job.steps.get("documentation")
    if step is None or step.status != "succeeded":
        return
    try:
        snapshot = build_documentation_snapshot(
            step.output.get("content"),
            schema=load_documentation_schema(),
            checkout=source.checkout,
            repo_path=source.repo_path,
            service_id=job.service_id,
            commit_sha=source.commit_sha,
            source=change_source,
            delete_missing=change_source == "reanalyze",
            require_overview=True,
            limit_sections=True,
            replace_layout=True,
        )
        writer.apply(snapshot)
    except AnalyzerError as exc:
        _fail_step(job, steps, step, exc, routing_key=routing_key, attempts=attempts)
        return
    except Exception:
        failure = AnalyzerError("UNHANDLED", "Не удалось записать документацию")
        _fail_step(job, steps, step, failure, routing_key=routing_key, attempts=attempts)
        return
    get_logger().info(
        "Документация записана",
        event_type="documentation_saved",
        step="documentation",
        job_id=job.job_id,
        service_id=job.service_id,
        schema="documentation",
        section_count=len(snapshot.sections),
        source=snapshot.source,
    )


def _fail_step(
    job: JobCheckpoint,
    steps: StepStore,
    step: StepCheckpoint,
    failure: AnalyzerError,
    *,
    routing_key: str,
    attempts: int,
) -> None:
    step.status = "failed"
    step.error_code = failure.code
    step.error_message = failure.message
    steps.save(job.job_id, job.service_id, step)
    get_logger().info(
        "Документация не записана",
        event_type="documentation_rejected",
        step="documentation",
        job_id=job.job_id,
        service_id=job.service_id,
        schema="documentation",
        error_code=failure.code,
    )
    apply_failure(job, failure, max_attempts=attempts, routing_key=routing_key)


def _section(item: Mapping[str, Any], root: Path) -> StoredSection:
    slug = _text(item.get("slug"), "Slug раздела пуст")
    title = item.get("title")
    if not isinstance(title, str):
        raise AnalyzerError("LLM_SCHEMA", "Заголовок раздела не строка")
    body = item.get("body_md")
    if not isinstance(body, str) or body == "" or len(body) > _MAX_BODY:
        raise AnalyzerError("LLM_SCHEMA", "Длина текста раздела больше 20000")
    _check_russian(body)
    parent = item.get("parent_slug")
    if parent is not None and not isinstance(parent, str):
        raise AnalyzerError("LLM_SCHEMA", "Родитель раздела не строка")
    position = item.get("position", 0)
    if type(position) is not int or position < 0:
        raise AnalyzerError("LLM_SCHEMA", "Позиция раздела не число")
    raw_refs = item.get("source_refs")
    if not isinstance(raw_refs, list) or not raw_refs:
        raise AnalyzerError("LLM_SCHEMA", "У раздела нет source_ref")
    anchors = tuple(_anchor(_as_dict(ref, "source_ref не объект"), root) for ref in raw_refs)
    digest = hashlib.sha256(body.encode("utf-8")).hexdigest()
    return StoredSection(
        slug=slug,
        title=title,
        body_md=body,
        body_hash=digest,
        parent_slug=parent if isinstance(parent, str) else None,
        position=position,
        source_refs=anchors,
    )


def _anchor(ref: Mapping[str, Any], root: Path) -> SourceAnchor:
    start = ref.get("start_line")
    end = ref.get("end_line")
    if type(start) is not int or type(end) is not int or start < 1 or end < 1:
        raise AnalyzerError("LLM_SCHEMA", "Строки source_ref не числа")
    if end < start:
        raise AnalyzerError("LLM_SCHEMA", "Конец диапазона меньше начала")
    path = _resolve(root, ref.get("path"))
    if end > _line_count(path):
        raise AnalyzerError("LLM_SCHEMA", "Конец диапазона больше числа строк файла")
    return SourceAnchor(path=path.relative_to(root).as_posix(), start_line=start, end_line=end)


def _check_russian(body: str) -> None:
    plain = _FENCE.sub("", body)
    total = 0
    cyrillic = 0
    for char in plain:
        if not char.isalpha():
            continue
        total += 1
        if "\u0400" <= char <= "\u04ff":
            cyrillic += 1
    if total < _MIN_LETTERS:
        return
    if cyrillic * 2 < total:
        raise RussianRatio()


def _resolve(root: Path, raw: object) -> Path:
    if not isinstance(raw, str) or raw == "" or raw.startswith(("/", "\\")) or "\\" in raw:
        raise SourceRefMissing()
    parts = Path(raw).parts
    if ".." in parts:
        raise SourceRefMissing()
    candidate = root.joinpath(*parts)
    if not _inside(root, candidate) or not candidate.is_file():
        raise SourceRefMissing()
    return candidate


def _line_count(path: Path) -> int:
    text = path.read_text(encoding="utf-8", errors="replace")
    if text == "":
        return 0
    return len(text.splitlines())


def _service_root(checkout: Path, repo_path: str) -> Path:
    if repo_path == "":
        return checkout
    parts = Path(repo_path).parts
    if repo_path.startswith(("/", "\\")) or "\\" in repo_path or ".." in parts:
        raise ValueError("Путь репозитория выходит за каталог клона")
    return checkout.joinpath(*parts)


def _readme(root: Path) -> str:
    chunks: list[str] = []
    for path in sorted(root.iterdir(), key=lambda item: item.name):
        if not path.name.lower().startswith("readme"):
            continue
        if not _inside(root, path) or not path.is_file():
            continue
        chunks.append(path.read_text(encoding="utf-8", errors="replace"))
    return "\n".join(chunks)


def _inside(root: Path, path: Path) -> bool:
    try:
        path.resolve().relative_to(root.resolve())
    except (OSError, ValueError):
        return False
    return True


def _system_prompt() -> str:
    return f"{_fenced(_SYSTEM_PROMPT_PATH)}\n\n{_fenced(_SKILL_PATH)}"


def _fenced(path: Path) -> str:
    raw = path.read_text(encoding="utf-8")
    marker = "```text\n"
    start = raw.index(marker) + len(marker)
    end = raw.index("\n```", start)
    return raw[start:end]


def _clean(value: object) -> object:
    if isinstance(value, str):
        cleaned, _literals, _names = sanitize_text(value)
        return cleaned
    if isinstance(value, Mapping):
        return {str(key): _clean(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_clean(item) for item in value]
    return value


def _copy_operations(operations: Mapping[str, Any] | Sequence[Any]) -> Any:
    if isinstance(operations, Mapping):
        return dict(operations)
    if isinstance(operations, Sequence) and not isinstance(operations, str):
        return list(operations)
    raise ValueError("Операции документации не список и не объект")


def _as_dict(value: object, message: str) -> dict[str, Any]:
    if not isinstance(value, dict):
        raise AnalyzerError("LLM_SCHEMA", message)
    return value


def _text(value: object, message: str) -> str:
    if not isinstance(value, str) or value == "":
        raise AnalyzerError("LLM_SCHEMA", message)
    return value
