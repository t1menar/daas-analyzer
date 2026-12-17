"""Шаг chunks: план границ, нарезка текста, doc_chunk и сообщение job.index."""

from __future__ import annotations

import json
import re
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any, Protocol
from uuid import UUID, uuid4

from jsonschema import Draft202012Validator

from daas_analyzer.domain.chunk_id import CHUNK_TEXT_MAX, chunk_point_id, content_hash
from daas_analyzer.domain.errors import AnalyzerError, LlmSchema, apply_failure
from daas_analyzer.domain.models import ChunkDraft, IndexMessage, JobCheckpoint, StepCheckpoint
from daas_analyzer.llm.client import ChatMessage, LlmClient
from daas_analyzer.llm.embed import embedding_source_name
from daas_analyzer.log import get_logger
from daas_analyzer.parsers.treesitter import SourceSymbol, extract_source
from daas_analyzer.pipelines.init import StepPlan, StepStore, resume_init_steps

_SCHEMA_PATH = Path(__file__).with_name("chunks.schema.json")
_PACKAGE = Path(__file__).resolve().parents[2]
_SYSTEM_PROMPT_PATH = _PACKAGE / "prompts" / "system.md"
_SKILL_PATH = _PACKAGE / "skills" / "chunking.md"
_HEADING = re.compile(r"#{1,6}[ \t]+\S")
_KINDS = frozenset({"function", "method"})


class ChunkWriter(Protocol):
    """Запись чанков и постановка job.index. SQL здесь нет."""

    def replace(
        self,
        *,
        service_id: str,
        commit_sha: str,
        embedding_source: str,
        chunks: Sequence[ChunkDraft],
        trace_id: str,
    ) -> IndexMessage: ...


@dataclass(frozen=True)
class ChunkSection:
    """Раздел, из которого воркер вырезает текст. Модели уходит только длина."""

    section_id: str
    slug: str
    title: str
    body_md: str


@dataclass(frozen=True)
class ChunksInput:
    """Вход шага: разделы, функции и корень клона."""

    repo_path: str
    commit_sha: str
    root: Path
    sections: tuple[ChunkSection, ...]
    symbols: tuple[SourceSymbol, ...]


def load_chunks_schema() -> dict[str, Any]:
    """Схема chunks из контракта. Файл совпадает со спекой."""

    loaded = json.loads(_SCHEMA_PATH.read_text(encoding="utf-8"))
    if not isinstance(loaded, dict):
        raise ValueError("Схема chunks не объект")
    return loaded


def collect_chunks_input(
    checkout: Path,
    *,
    repo_path: str,
    commit_sha: str,
    sections: Sequence[ChunkSection],
) -> ChunksInput:
    """Собирает функции tree-sitter. Текст разделов в промпт не копируется."""

    root = _service_root(checkout, repo_path)
    if not root.is_dir():
        raise ValueError("Каталог репозитория не найден")
    slugs: set[str] = set()
    prepared: list[ChunkSection] = []
    for section in sections:
        UUID(section.section_id)
        if section.slug in slugs:
            raise ValueError("Slug раздела повторяется")
        slugs.add(section.slug)
        prepared.append(section)
    extracted = extract_source(root)
    return ChunksInput(
        repo_path=repo_path,
        commit_sha=commit_sha,
        root=root,
        sections=tuple(sorted(prepared, key=lambda item: item.slug)),
        symbols=_functions(extracted.symbols),
    )


def build_chunks_messages(source: ChunksInput, *, token_ceiling: int) -> tuple[ChatMessage, ...]:
    """System из system.md и скилла. User содержит длины разделов и строки функций."""

    payload = {
        "schema": "chunks",
        "token_ceiling": token_ceiling,
        "input": {
            "commit_sha": source.commit_sha,
            "repo_path": source.repo_path,
            "sections": [
                {"slug": section.slug, "body_chars": len(section.body_md)}
                for section in source.sections
            ],
            "functions": [
                {
                    "path": symbol.path,
                    "start_line": symbol.start_line,
                    "end_line": symbol.end_line,
                }
                for symbol in source.symbols
            ],
        },
    }
    user = json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return (ChatMessage("system", _system_prompt()), ChatMessage("user", user))


def build_chunk_drafts(
    content: Mapping[str, Any],
    source: ChunksInput,
    *,
    service_id: str,
    max_chars: int,
    max_lines: int,
) -> tuple[ChunkDraft, ...]:
    """Режет текст по плану. Пустой план строит границы сам. Неверный план - LLM_SCHEMA."""

    if not Draft202012Validator(load_chunks_schema()).is_valid(content):
        raise LlmSchema("Ответ chunks не прошёл схему")
    doc_plan = content.get("doc_chunks")
    code_plan = content.get("code_chunks")
    if not isinstance(doc_plan, list) or not isinstance(code_plan, list):
        raise LlmSchema("Ответ chunks не прошёл схему")
    if not doc_plan and not code_plan:
        return _deterministic(
            source, service_id=service_id, max_chars=max_chars, max_lines=max_lines
        )
    return _from_plan(
        doc_plan,
        code_plan,
        source,
        service_id=service_id,
        max_chars=max_chars,
        max_lines=max_lines,
    )


def execute_chunks(
    job: JobCheckpoint,
    client: LlmClient,
    steps: StepStore,
    writer: ChunkWriter,
    source: ChunksInput,
    *,
    routing_key: str = "job.init",
    clock: Callable[[], datetime] | None = None,
    fixture_key: str = "",
    trace_id: str = "",
) -> JobCheckpoint:
    """Вызывает модель или берёт чекпоинт, затем пишет чанки и job.index."""

    ceiling = client.settings.step_token_ceiling_chunks
    messages = build_chunks_messages(source, token_ceiling=ceiling)
    plan = StepPlan(
        step_code="chunks",
        schema_name="chunks",
        role="analysis",
        messages=messages,
        schema=load_chunks_schema(),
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
        client,
        routing_key=routing_key,
        trace_id=trace_id or str(uuid4()),
    )
    return result


def _persist(
    job: JobCheckpoint,
    steps: StepStore,
    writer: ChunkWriter,
    source: ChunksInput,
    client: LlmClient,
    *,
    routing_key: str,
    trace_id: str,
) -> None:
    step = job.steps.get("chunks")
    if step is None or step.status != "succeeded":
        return
    attempts = client.settings.job_max_attempts
    content = step.output.get("content")
    if not isinstance(content, Mapping):
        _fail(job, steps, step, LlmSchema("Ответ chunks не прошёл схему"), routing_key, attempts)
        return
    try:
        drafts = build_chunk_drafts(
            content,
            source,
            service_id=job.service_id,
            max_chars=client.settings.doc_chunk_max_chars,
            max_lines=client.settings.code_chunk_max_lines,
        )
        order = writer.replace(
            service_id=job.service_id,
            commit_sha=source.commit_sha,
            embedding_source=embedding_source_name(
                client.settings.llm_provider,
                client.settings.bridge_embedding_mode,
            ),
            chunks=drafts,
            trace_id=trace_id,
        )
    except AnalyzerError as exc:
        _fail(job, steps, step, exc, routing_key, attempts)
        return
    except Exception:
        _fail(
            job,
            steps,
            step,
            AnalyzerError("UNHANDLED", "Не удалось записать чанки"),
            routing_key,
            attempts,
        )
        return
    doc_count = sum(1 for item in drafts if item.kind == "doc")
    get_logger().info(
        "Чанки записаны",
        event_type="chunks_saved",
        step="chunks",
        job_id=job.job_id,
        service_id=job.service_id,
        schema="chunks",
        trace_id=trace_id,
        chunk_count=len(drafts),
        doc_count=doc_count,
        code_count=len(drafts) - doc_count,
        upsert_count=len(order.upserts),
        delete_count=len(order.deletes),
    )


def _fail(
    job: JobCheckpoint,
    steps: StepStore,
    step: StepCheckpoint,
    failure: AnalyzerError,
    routing_key: str,
    attempts: int,
) -> None:
    step.status = "failed"
    step.error_code = failure.code
    step.error_message = failure.message
    steps.save(job.job_id, job.service_id, step)
    get_logger().info(
        "План чанков отклонен",
        event_type="chunks_rejected",
        step="chunks",
        job_id=job.job_id,
        service_id=job.service_id,
        schema="chunks",
        error_code=failure.code,
    )
    apply_failure(job, failure, max_attempts=attempts, routing_key=routing_key)


def _deterministic(
    source: ChunksInput,
    *,
    service_id: str,
    max_chars: int,
    max_lines: int,
) -> tuple[ChunkDraft, ...]:
    drafts: list[ChunkDraft] = []
    limit = min(max_chars, CHUNK_TEXT_MAX)
    for section in source.sections:
        ordinal = 0
        for start, end in _doc_ranges(section.body_md, limit):
            text = section.body_md[start:end]
            if text.strip() == "":
                continue
            stable = f"{section.section_id}:{ordinal}"
            drafts.append(
                _doc_draft(
                    service_id=service_id,
                    section_id=section.section_id,
                    ordinal=ordinal,
                    stable_key=stable,
                    text=text,
                )
            )
            ordinal += 1
    files = _file_cache(source.root, [symbol.path for symbol in source.symbols])
    for symbol in source.symbols:
        lines = files.get(symbol.path)
        if lines is None:
            continue
        for start, end in _code_windows(
            symbol.start_line,
            min(symbol.end_line, len(lines)),
            lines,
            max_lines,
            CHUNK_TEXT_MAX,
        ):
            text = _bounded_text(lines, start, end)
            if text.strip() == "":
                continue
            drafts.append(
                _code_draft(
                    service_id=service_id, path=symbol.path, start=start, end=end, text=text
                )
            )
    return tuple(drafts)


def _from_plan(
    doc_plan: Sequence[Any],
    code_plan: Sequence[Any],
    source: ChunksInput,
    *,
    service_id: str,
    max_chars: int,
    max_lines: int,
) -> tuple[ChunkDraft, ...]:
    by_slug = {section.slug: section for section in source.sections}
    limit = min(max_chars, CHUNK_TEXT_MAX)
    drafts: list[ChunkDraft] = []
    ordinals: dict[str, int] = {}
    for item in doc_plan:
        if not isinstance(item, Mapping):
            raise LlmSchema("План чанков выходит за текст раздела")
        slug = item.get("section_slug")
        start = item.get("start_char")
        end = item.get("end_char")
        section = by_slug.get(slug) if isinstance(slug, str) else None
        if (
            section is None
            or not isinstance(start, int)
            or not isinstance(end, int)
            or isinstance(start, bool)
            or isinstance(end, bool)
        ):
            raise LlmSchema("План чанков выходит за текст раздела")
        if start < 0 or end > len(section.body_md) or end <= start:
            raise LlmSchema("План чанков выходит за текст раздела")
        if end - start > limit:
            raise LlmSchema("Кусок документа длиннее предела")
        text = section.body_md[start:end]
        if len(text) > CHUNK_TEXT_MAX:
            raise LlmSchema("Текст чанка длиннее 4000 символов")
        if text.strip() == "":
            continue
        ordinal = ordinals.get(section.section_id, 0)
        ordinals[section.section_id] = ordinal + 1
        drafts.append(
            _doc_draft(
                service_id=service_id,
                section_id=section.section_id,
                ordinal=ordinal,
                stable_key=f"{section.section_id}:{ordinal}",
                text=text,
            )
        )
    seen: set[tuple[str, int, int]] = set()
    for item in code_plan:
        if not isinstance(item, Mapping):
            raise LlmSchema("План чанков выходит за файл")
        path = item.get("path")
        start = item.get("start_line")
        end = item.get("end_line")
        if (
            not isinstance(path, str)
            or not isinstance(start, int)
            or not isinstance(end, int)
            or isinstance(start, bool)
            or isinstance(end, bool)
        ):
            raise LlmSchema("План чанков выходит за файл")
        lines = _read_lines(source.root, path)
        if lines is None or start < 1 or end < start or end > len(lines):
            raise LlmSchema("План чанков выходит за файл")
        if end - start + 1 > max_lines:
            raise LlmSchema("Кусок кода длиннее предела")
        text = "".join(lines[start - 1 : end])
        if len(text) > CHUNK_TEXT_MAX:
            raise LlmSchema("Текст чанка длиннее 4000 символов")
        if text.strip() == "" or (path, start, end) in seen:
            continue
        seen.add((path, start, end))
        drafts.append(
            _code_draft(service_id=service_id, path=path, start=start, end=end, text=text)
        )
    return tuple(drafts)


def _doc_draft(
    *,
    service_id: str,
    section_id: str,
    ordinal: int,
    stable_key: str,
    text: str,
) -> ChunkDraft:
    return ChunkDraft(
        chunk_id=chunk_point_id("doc", service_id, stable_key),
        kind="doc",
        section_id=section_id,
        ordinal=ordinal,
        path="",
        start_line=None,
        end_line=None,
        stable_key=stable_key,
        text=text,
        content_hash=content_hash(text),
    )


def _code_draft(*, service_id: str, path: str, start: int, end: int, text: str) -> ChunkDraft:
    stable = f"{path}:{start}:{end}"
    return ChunkDraft(
        chunk_id=chunk_point_id("code", service_id, stable),
        kind="code",
        section_id=None,
        ordinal=0,
        path=path,
        start_line=start,
        end_line=end,
        stable_key=stable,
        text=text,
        content_hash=content_hash(text),
    )


def _doc_ranges(text: str, limit: int) -> tuple[tuple[int, int], ...]:
    if text.strip() == "" or limit < 1:
        return ()
    starts = _heading_starts(text)
    ranges: list[tuple[int, int]] = []
    for index, start in enumerate(starts):
        end = starts[index + 1] if index + 1 < len(starts) else len(text)
        if end <= start:
            continue
        if end - start <= limit:
            ranges.append((start, end))
            continue
        ranges.extend(_pack(text, start, end, limit))
    return tuple(ranges)


def _heading_starts(text: str) -> list[int]:
    starts = [0]
    fenced = False
    offset = 0
    for line in text.splitlines(keepends=True):
        stripped = line.lstrip()
        if stripped.startswith("```"):
            fenced = not fenced
        elif not fenced and _HEADING.match(line) and offset != 0:
            starts.append(offset)
        offset += len(line)
    return starts


def _pack(text: str, start: int, end: int, limit: int) -> list[tuple[int, int]]:
    pieces: list[tuple[int, int]] = []
    cursor = start
    while cursor < end:
        if end - cursor <= limit:
            pieces.append((cursor, end))
            break
        window = text[cursor : cursor + limit]
        paragraph = window.rfind("\n\n")
        if paragraph > 0:
            pieces.append((cursor, cursor + paragraph))
            cursor += paragraph
            while cursor < end and text[cursor] == "\n":
                cursor += 1
            continue
        space = _last_space(window)
        if space > 0:
            pieces.append((cursor, cursor + space))
            cursor += space
            while cursor < end and text[cursor] in " \t":
                cursor += 1
            continue
        pieces.append((cursor, cursor + limit))
        cursor += limit
    return pieces


def _last_space(window: str) -> int:
    for index in range(len(window) - 1, 0, -1):
        if window[index].isspace():
            return index
    return 0


def _code_windows(
    start: int,
    end: int,
    lines: Sequence[str],
    max_lines: int,
    max_chars: int,
) -> list[tuple[int, int]]:
    if max_lines < 1 or start > end:
        return []
    windows: list[tuple[int, int]] = []
    cursor = start
    while cursor <= end:
        limit_line = min(end, cursor + max_lines - 1)
        taken = cursor
        used = 0
        line_no = cursor
        while line_no <= limit_line:
            piece = lines[line_no - 1] if line_no - 1 < len(lines) else "\n"
            if used + len(piece) > max_chars and line_no > cursor:
                break
            used += len(piece)
            taken = line_no
            if len(piece) > max_chars:
                break
            line_no += 1
        windows.append((cursor, taken))
        cursor = taken + 1
    return windows


def _bounded_text(lines: Sequence[str], start: int, end: int) -> str:
    text = "".join(lines[start - 1 : end])
    if len(text) > CHUNK_TEXT_MAX:
        return text[:CHUNK_TEXT_MAX]
    return text


def _functions(symbols: Sequence[SourceSymbol]) -> tuple[SourceSymbol, ...]:
    chosen: list[SourceSymbol] = []
    ordered = sorted(
        (item for item in symbols if item.kind in _KINDS),
        key=lambda item: (
            item.path,
            item.start_line,
            item.start_line - item.end_line,
            item.end_line,
        ),
    )
    for symbol in ordered:
        if any(
            symbol.path == other.path
            and other.start_line <= symbol.start_line
            and symbol.end_line <= other.end_line
            for other in chosen
        ):
            continue
        chosen.append(symbol)
    chosen.sort(key=lambda item: (item.path, item.start_line, item.end_line))
    return tuple(chosen)


def _file_cache(root: Path, paths: Sequence[str]) -> dict[str, tuple[str, ...] | None]:
    cache: dict[str, tuple[str, ...] | None] = {}
    for path in paths:
        if path not in cache:
            cache[path] = _read_lines(root, path)
    return cache


def _read_lines(root: Path, relative: str) -> tuple[str, ...] | None:
    path = _relative_path(root, relative)
    if path is None or not path.is_file() or path.is_symlink():
        return None
    try:
        text = path.read_text(encoding="utf-8")
    except (OSError, UnicodeError):
        return None
    return tuple(text.splitlines(keepends=True))


def _relative_path(root: Path, relative: str) -> Path | None:
    if relative == "" or relative.startswith(("/", "\\")) or "\\" in relative:
        return None
    parts = Path(relative).parts
    if ".." in parts:
        return None
    path = root.joinpath(*parts)
    if not _inside(root, path):
        return None
    return path


def _system_prompt() -> str:
    return f"{_fenced(_SYSTEM_PROMPT_PATH)}\n\n{_fenced(_SKILL_PATH)}"


def _fenced(path: Path) -> str:
    raw = path.read_text(encoding="utf-8")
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


def _inside(root: Path, path: Path) -> bool:
    try:
        path.resolve().relative_to(root.resolve())
    except ValueError:
        return False
    return True
