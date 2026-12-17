"""Шаг api: операции и контракты в Postgres, чекпоинт job_step."""

from __future__ import annotations

import json
import re
from collections.abc import Callable, Mapping, Sequence
from datetime import datetime
from pathlib import Path
from typing import Any, Protocol

from jsonschema import Draft202012Validator

from daas_analyzer.domain.models import ApiContractRecord, ApiOperationRecord, JobCheckpoint
from daas_analyzer.llm.client import ChatMessage, LlmClient
from daas_analyzer.log import get_logger
from daas_analyzer.parsers.contracts import ContractExtract, ParsedContract, extract_contracts
from daas_analyzer.parsers.treesitter import SourceSymbol, extract_source
from daas_analyzer.pipelines.init import StepPlan, StepStore, resume_init_steps

_SCHEMA_PATH = Path(__file__).with_name("api.schema.json")
_SYSTEM_PROMPT_PATH = Path(__file__).resolve().parents[2] / "prompts" / "system.md"
_HTTP_VERBS = frozenset(
    {"GET", "POST", "PUT", "PATCH", "DELETE", "HEAD", "OPTIONS", "TRACE", "CONNECT"}
)
_DB_KIND = {"http": "openapi", "grpc": "proto", "broker": "asyncapi"}
_GRPC_METHOD = re.compile(
    r"^[A-Za-z_][A-Za-z0-9_]*(?:\.[A-Za-z_][A-Za-z0-9_]*)+/[A-Za-z_][A-Za-z0-9_]*$"
)
_CYRILLIC = re.compile(r"[А-Яа-яЁё]")
_PHRASE_MARK = ".!?…"


class ApiCatalog(Protocol):
    """Замена контрактов и операций сервиса. SQL здесь нет."""

    def replace(
        self,
        service_id: str,
        *,
        commit_sha: str,
        contracts: Sequence[ApiContractRecord],
        operations: Sequence[ApiOperationRecord],
    ) -> None: ...


class ApiInput:
    """Вход шага: факты, разобранные контракты и unparsed до 400 строк."""

    def __init__(
        self,
        *,
        repo_path: str,
        commit_sha: str,
        facts: Sequence[Mapping[str, Any]],
        contracts: Sequence[Mapping[str, Any]],
        unparsed_files: Sequence[Mapping[str, Any]],
        parse_errors: Sequence[Mapping[str, Any]],
        symbols: Sequence[SourceSymbol] = (),
        parsed: Sequence[ParsedContract] = (),
    ) -> None:
        self.repo_path = repo_path
        self.commit_sha = commit_sha
        self.facts = tuple(dict(item) for item in facts)
        self.contracts = tuple(dict(item) for item in contracts)
        self.unparsed_files = tuple(dict(item) for item in unparsed_files)
        self.parse_errors = tuple(dict(item) for item in parse_errors)
        self.symbols = tuple(symbols)
        self.parsed = tuple(parsed)


def load_api_schema() -> dict[str, Any]:
    """Схема api из контракта. Файл совпадает со спекой."""

    loaded = json.loads(_SCHEMA_PATH.read_text(encoding="utf-8"))
    if not isinstance(loaded, dict):
        raise ValueError("Схема api не объект")
    return loaded


def collect_api_input(checkout: Path, *, repo_path: str, commit_sha: str) -> ApiInput:
    """Собирает факты tree-sitter, контракты и unparsed внутри repo_path."""

    root = _service_root(checkout, repo_path)
    if not root.is_dir():
        raise ValueError("Каталог репозитория не найден")
    extracted = extract_source(root)
    contracts = extract_contracts(root)
    skipped = _contract_paths(contracts)
    facts = tuple(
        {
            "path": symbol.path,
            "start_line": symbol.start_line,
            "end_line": symbol.end_line,
            "symbol": symbol.symbol,
            "kind": symbol.kind,
        }
        for symbol in extracted.symbols
    )
    unparsed = tuple(
        item for item in extracted.unparsed_inputs() if str(item["path"]) not in skipped
    )
    public = tuple(_public_contract(item) for item in contracts.contracts)
    errors = tuple({"path": item.path, "reason": item.reason} for item in contracts.errors)
    return ApiInput(
        repo_path=repo_path,
        commit_sha=commit_sha,
        facts=facts,
        contracts=public,
        unparsed_files=unparsed,
        parse_errors=errors,
        symbols=extracted.symbols,
        parsed=contracts.contracts,
    )


def build_api_messages(source: ApiInput, *, token_ceiling: int) -> tuple[ChatMessage, ...]:
    """System из system.md и user с именем схемы, потолком и JSON входа."""

    payload = {
        "schema": "api",
        "token_ceiling": token_ceiling,
        "input": {
            "commit_sha": source.commit_sha,
            "repo_path": source.repo_path,
            "facts": [dict(item) for item in source.facts],
            "contracts": [dict(item) for item in source.contracts],
            "unparsed_files": [dict(item) for item in source.unparsed_files],
            "parse_errors": [dict(item) for item in source.parse_errors],
        },
    }
    user = json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return (ChatMessage("system", _system_prompt()), ChatMessage("user", user))


def execute_api(
    job: JobCheckpoint,
    client: LlmClient,
    steps: StepStore,
    catalog: ApiCatalog,
    source: ApiInput,
    *,
    routing_key: str = "job.init",
    clock: Callable[[], datetime] | None = None,
    fixture_key: str = "",
) -> JobCheckpoint:
    """Вызывает модель или берёт чекпоинт, затем пишет операции и контракты."""

    ceiling = client.settings.step_token_ceiling_api
    messages = build_api_messages(source, token_ceiling=ceiling)
    plan = StepPlan(
        step_code="api",
        schema_name="api",
        role="analysis",
        messages=messages,
        schema=load_api_schema(),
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
    _write_catalog(result, catalog, source)
    return result


def _write_catalog(job: JobCheckpoint, catalog: ApiCatalog, source: ApiInput) -> None:
    step = job.steps.get("api")
    if step is None or step.status != "succeeded":
        return
    content = step.output.get("content")
    if not isinstance(content, Mapping) or not _valid(content):
        get_logger().warning(
            "Ответ API не записан",
            event_type="api_rejected",
            step="api",
            job_id=job.job_id,
            service_id=job.service_id,
            schema="api",
        )
        return
    operations = _accept(content, source)
    records = tuple(
        ApiContractRecord(kind=item.kind, name=item.name, spec=dict(item.spec))
        for item in source.parsed
    )
    catalog.replace(
        job.service_id,
        commit_sha=source.commit_sha,
        contracts=records,
        operations=operations,
    )
    get_logger().info(
        "Операции API записаны",
        event_type="api_saved",
        step="api",
        job_id=job.job_id,
        service_id=job.service_id,
        schema="api",
        operation_count=len(operations),
        contract_count=len(records),
    )


def _valid(content: Mapping[str, Any]) -> bool:
    return bool(Draft202012Validator(load_api_schema()).is_valid(content))


def _accept(content: Mapping[str, Any], source: ApiInput) -> tuple[ApiOperationRecord, ...]:
    raw = content.get("operations")
    if not isinstance(raw, list):
        return ()
    accepted: list[ApiOperationRecord] = []
    seen: set[tuple[str, str, str]] = set()
    for item in raw:
        if not isinstance(item, Mapping):
            continue
        normalized = _normalize(item)
        if normalized is None:
            continue
        kind, method, path = normalized
        summary = item.get("summary_ru")
        if not isinstance(summary, str) or not _one_phrase(summary):
            continue
        fact = _match_fact(kind, method, path, source.symbols)
        contract = _match_contract(kind, method, path, source.parsed)
        if fact is None and contract is None:
            continue
        db_kind = _DB_KIND[kind]
        key = (db_kind, method, path)
        if key in seen:
            continue
        seen.add(key)
        accepted.append(
            ApiOperationRecord(
                kind=db_kind,
                method=method,
                path_or_name=path,
                summary=summary.strip(),
                code_path=None if fact is None else fact.path,
                code_start=None if fact is None else fact.start_line,
                code_end=None if fact is None else fact.end_line,
                contract_kind=None if contract is None else contract.kind,
                contract_name=None if contract is None else contract.name,
            )
        )
    return tuple(accepted)


def _normalize(item: Mapping[str, Any]) -> tuple[str, str, str] | None:
    kind = item.get("kind")
    method = item.get("method")
    path = item.get("path_or_name")
    if not isinstance(kind, str) or not isinstance(method, str) or not isinstance(path, str):
        return None
    if kind == "http":
        verb = method.strip().upper()
        route = path.strip()
        if verb not in _HTTP_VERBS or not route.startswith("/") or _broken(route):
            return None
        return kind, verb, route
    if kind == "grpc":
        name = method.strip()
        target = path.strip()
        if _GRPC_METHOD.fullmatch(name) is None or target == "" or _broken(target):
            return None
        return kind, name, target
    if kind == "broker":
        action = method.strip().lower()
        topic = path.strip()
        if action not in {"publish", "consume"} or topic == "" or _broken(topic):
            return None
        return kind, action, topic
    return None


def _broken(value: str) -> bool:
    return any(char in value for char in "\n\r")


def _one_phrase(text: str) -> bool:
    phrase = text.strip()
    if phrase == "" or any(char in phrase for char in "\n\r"):
        return False
    if _CYRILLIC.search(phrase) is None:
        return False
    marks = [index for index, char in enumerate(phrase) if char in _PHRASE_MARK]
    if len(marks) > 1:
        return False
    return len(marks) == 0 or marks[0] == len(phrase) - 1


def _match_fact(
    kind: str,
    method: str,
    path: str,
    symbols: Sequence[SourceSymbol],
) -> SourceSymbol | None:
    if kind == "http":
        return _match_http(method, path, symbols)
    if kind == "grpc":
        return _match_grpc(method, symbols)
    return _match_broker(path, symbols)


def _match_http(method: str, path: str, symbols: Sequence[SourceSymbol]) -> SourceSymbol | None:
    fallback: SourceSymbol | None = None
    for symbol in symbols:
        if symbol.kind != "route":
            continue
        verb, route = _route_parts(symbol.symbol)
        if route != path:
            continue
        if verb == method:
            return symbol
        if verb is None and fallback is None:
            fallback = symbol
    return fallback


def _route_parts(symbol: str) -> tuple[str | None, str | None]:
    pieces = symbol.split(" ", 1)
    if len(pieces) != 2 or not pieces[1].startswith("/"):
        return None, None
    verb = pieces[0].upper()
    route = pieces[1].strip()
    if verb in _HTTP_VERBS:
        return verb, route
    return None, route


def _match_grpc(method: str, symbols: Sequence[SourceSymbol]) -> SourceSymbol | None:
    rpc = method.rsplit("/", 1)[-1]
    service = method.split("/")[0].rsplit(".", 1)[-1]
    method_symbol: SourceSymbol | None = None
    has_service = False
    for symbol in symbols:
        if method in symbol.symbol or method in symbol.signature:
            return symbol
        if symbol.structure == "grpc" and service in symbol.symbol:
            has_service = True
        if symbol.kind == "method" and (symbol.symbol == rpc or symbol.symbol.endswith(f".{rpc}")):
            if method_symbol is None:
                method_symbol = symbol
    if has_service and method_symbol is not None:
        return method_symbol
    return None


def _match_broker(topic: str, symbols: Sequence[SourceSymbol]) -> SourceSymbol | None:
    for symbol in symbols:
        if topic in symbol.symbol or topic in symbol.signature:
            return symbol
    return None


def _match_contract(
    kind: str,
    method: str,
    path: str,
    parsed: Sequence[ParsedContract],
) -> ParsedContract | None:
    for contract in parsed:
        for operation in contract.operations:
            if (
                operation.kind == kind
                and operation.method == method
                and operation.path_or_name == path
            ):
                return contract
    return None


def _public_contract(item: ParsedContract) -> dict[str, Any]:
    return {
        "kind": item.kind,
        "name": item.name,
        "operations": [
            {
                "kind": operation.kind,
                "method": operation.method,
                "path_or_name": operation.path_or_name,
            }
            for operation in item.operations
        ],
    }


def _contract_paths(extracted: ContractExtract) -> set[str]:
    names = {item.name for item in extracted.contracts}
    names.update(item.path for item in extracted.errors)
    return names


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


def _inside(root: Path, path: Path) -> bool:
    try:
        path.resolve().relative_to(root.resolve())
    except (OSError, ValueError):
        return False
    return True
