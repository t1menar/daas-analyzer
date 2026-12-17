"""Разбор OpenAPI, proto и AsyncAPI без LLM.

Ошибка одного файла не останавливает обход: путь попадает в parse_errors,
текст файла в эту запись и в лог не копируется.
"""

from __future__ import annotations

import json
import os
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml

from daas_analyzer.log import get_logger

_OPENAPI_NAMES = frozenset({"openapi.yaml", "openapi.yml", "openapi.json"})
_ASYNCAPI_NAMES = frozenset({"asyncapi.yaml", "asyncapi.yml", "asyncapi.json"})
_HTTP_METHODS = (
    "get",
    "post",
    "put",
    "patch",
    "delete",
    "head",
    "options",
    "trace",
    "connect",
)
_SERVICE = re.compile(r"\bservice\s+([A-Za-z_]\w*)\s*\{")
_RPC = re.compile(r"\brpc\s+([A-Za-z_]\w*)\s*\(")
_PACKAGE = re.compile(r"\bpackage\s+([A-Za-z_][\w.]*)\s*;")
_SYNTAX = re.compile(r'\bsyntax\s*=\s*"(proto[23])"\s*;')
_LINE_COMMENT = re.compile(r"//.*?$", re.MULTILINE)
_BLOCK_COMMENT = re.compile(r"/\*.*?\*/", re.DOTALL)


class _BadContract(Exception):
    def __init__(self, reason: str) -> None:
        self.reason = reason
        super().__init__(reason)


@dataclass(frozen=True)
class ContractOperation:
    """Одна операция контракта. Содержимое файла здесь не хранится."""

    kind: str
    method: str
    path_or_name: str


@dataclass(frozen=True)
class ParsedContract:
    """Файл, который разобрался. spec пишется в api_contract, не в промпт."""

    kind: str
    name: str
    spec: dict[str, Any]
    operations: tuple[ContractOperation, ...]


@dataclass(frozen=True)
class ContractParseError:
    """Файл контракта не разобрался. reason без текста файла."""

    path: str
    reason: str


@dataclass(frozen=True)
class ContractExtract:
    """Контракты и ошибки одного каталога."""

    contracts: tuple[ParsedContract, ...]
    errors: tuple[ContractParseError, ...]


def extract_contracts(root: Path) -> ContractExtract:
    """Читает openapi.yaml, asyncapi.yaml и *.proto. Каталог `.git` пропускает."""

    if not root.exists():
        raise FileNotFoundError(root)
    if not root.is_dir():
        raise FileNotFoundError(root)
    parsed: list[ParsedContract] = []
    errors: list[ContractParseError] = []
    for path in _files(root):
        kind = _contract_kind(path)
        if kind is None:
            continue
        relative = path.relative_to(root).as_posix()
        if path.is_symlink() and not _inside(root, path):
            errors.append(ContractParseError(relative, "файл не читается"))
            continue
        text, reason = _read_text(path)
        if text is None:
            errors.append(ContractParseError(relative, reason or "файл не читается"))
            continue
        try:
            if kind == "proto":
                parsed.append(_proto(relative, text))
            elif path.suffix.lower() == ".json":
                parsed.append(_document(kind, relative, _load_json(text)))
            else:
                parsed.append(_document(kind, relative, _load_yaml(text)))
        except _BadContract as exc:
            errors.append(ContractParseError(relative, exc.reason))
    parsed.sort(key=lambda item: (item.name, item.kind))
    errors.sort(key=lambda item: item.path)
    result = ContractExtract(contracts=tuple(parsed), errors=tuple(errors))
    get_logger().info(
        "Контракты разобраны",
        event_type="contract_extract",
        contract_count=len(result.contracts),
        parse_error_count=len(result.errors),
    )
    return result


def _files(root: Path) -> list[Path]:
    found: list[Path] = []
    for directory, dirnames, filenames in os.walk(root):
        dirnames[:] = [name for name in dirnames if name != ".git"]
        base = Path(directory)
        found.extend(base / name for name in filenames)
    return found


def _contract_kind(path: Path) -> str | None:
    name = path.name.lower()
    if name in _OPENAPI_NAMES:
        return "openapi"
    if name in _ASYNCAPI_NAMES:
        return "asyncapi"
    if path.suffix.lower() == ".proto":
        return "proto"
    return None


def _read_text(path: Path) -> tuple[str | None, str | None]:
    try:
        data = path.read_bytes()
    except OSError:
        return None, "файл не читается"
    if b"\x00" in data:
        return None, "файл не в UTF-8"
    try:
        return data.decode("utf-8"), None
    except UnicodeDecodeError:
        return None, "файл не в UTF-8"


def _load_json(text: str) -> object:
    try:
        return json.loads(text)
    except json.JSONDecodeError:
        raise _BadContract("JSON не разбирается") from None


def _load_yaml(text: str) -> object:
    try:
        return yaml.safe_load(text)
    except yaml.YAMLError:
        raise _BadContract("YAML не разбирается") from None


def _document(kind: str, name: str, loaded: object) -> ParsedContract:
    plain = _plain(loaded)
    if not isinstance(plain, dict):
        raise _BadContract(_not_spec(kind))
    if kind == "openapi":
        if _version(plain, "openapi") is None and _version(plain, "swagger") is None:
            raise _BadContract("это не спецификация OpenAPI")
        operations = _openapi_operations(plain)
    else:
        if _version(plain, "asyncapi") is None:
            raise _BadContract("это не спецификация AsyncAPI")
        operations = _asyncapi_operations(plain)
    ordered = tuple(
        sorted(operations, key=lambda item: (item.kind, item.method, item.path_or_name))
    )
    return ParsedContract(kind=kind, name=name, spec=plain, operations=ordered)


def _not_spec(kind: str) -> str:
    if kind == "openapi":
        return "это не спецификация OpenAPI"
    return "это не спецификация AsyncAPI"


def _version(document: dict[str, Any], key: str) -> str | None:
    value = document.get(key)
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, (str, int, float)):
        return str(value)
    return None


def _openapi_operations(document: dict[str, Any]) -> list[ContractOperation]:
    paths = document.get("paths")
    if not isinstance(paths, dict):
        return []
    found: list[ContractOperation] = []
    for path, item in paths.items():
        if not isinstance(path, str) or not path.startswith("/") or not isinstance(item, dict):
            continue
        for key in item:
            if not isinstance(key, str):
                continue
            verb = key.lower()
            if verb in _HTTP_METHODS:
                found.append(ContractOperation("http", verb.upper(), path))
    return found


def _asyncapi_operations(document: dict[str, Any]) -> list[ContractOperation]:
    version = _version(document, "asyncapi") or ""
    if version.startswith("3"):
        return _asyncapi_v3(document)
    return _asyncapi_v2(document)


def _asyncapi_v2(document: dict[str, Any]) -> list[ContractOperation]:
    channels = document.get("channels")
    if not isinstance(channels, dict):
        return []
    found: list[ContractOperation] = []
    for name, channel in channels.items():
        if not isinstance(channel, dict):
            continue
        address = channel.get("address")
        topic = address if isinstance(address, str) and address.strip() != "" else str(name)
        if "publish" in channel:
            found.append(ContractOperation("broker", "publish", topic))
        if "subscribe" in channel:
            found.append(ContractOperation("broker", "consume", topic))
    return found


def _asyncapi_v3(document: dict[str, Any]) -> list[ContractOperation]:
    channels = document.get("channels")
    operations = document.get("operations")
    if not isinstance(channels, dict):
        channels = {}
    if not isinstance(operations, dict):
        return []
    found: list[ContractOperation] = []
    for operation in operations.values():
        if not isinstance(operation, dict):
            continue
        action = operation.get("action")
        if action == "send":
            method = "publish"
        elif action == "receive":
            method = "consume"
        else:
            continue
        topic = _channel_topic(channels, operation.get("channel"))
        if topic is None:
            continue
        found.append(ContractOperation("broker", method, topic))
    return found


def _channel_topic(channels: dict[str, Any], ref: object) -> str | None:
    if isinstance(ref, dict):
        address = ref.get("address")
        if isinstance(address, str) and address.strip() != "":
            return address
        pointer = ref.get("$ref")
        if isinstance(pointer, str):
            return _channel_topic(channels, pointer)
        return None
    if not isinstance(ref, str) or ref.strip() == "":
        return None
    key = ref.rsplit("/", 1)[-1] if ref.startswith("#/") else ref
    channel = channels.get(key)
    if isinstance(channel, dict):
        address = channel.get("address")
        if isinstance(address, str) and address.strip() != "":
            return address
    return key


def _proto(name: str, text: str) -> ParsedContract:
    stripped = _BLOCK_COMMENT.sub("", text)
    stripped = _LINE_COMMENT.sub("", stripped)
    package = ""
    package_match = _PACKAGE.search(stripped)
    if package_match is not None:
        package = package_match.group(1)
    syntax = ""
    syntax_match = _SYNTAX.search(stripped)
    if syntax_match is not None:
        syntax = syntax_match.group(1)
    services: list[dict[str, Any]] = []
    operations: list[ContractOperation] = []
    cursor = 0
    while True:
        match = _SERVICE.search(stripped, cursor)
        if match is None:
            break
        open_at = match.end() - 1
        block = _slice_block(stripped, open_at)
        if block is None:
            raise _BadContract("proto не разбирается")
        service = match.group(1)
        rpcs = _RPC.findall(block)
        services.append({"name": service, "rpcs": rpcs})
        prefix = f"{package}.{service}" if package else service
        for rpc in rpcs:
            full_name = f"{prefix}/{rpc}"
            operations.append(ContractOperation("grpc", full_name, full_name))
        cursor = open_at + len(block) + 2
    spec = {"syntax": syntax, "package": package, "services": services}
    ordered = tuple(
        sorted(operations, key=lambda item: (item.kind, item.method, item.path_or_name))
    )
    return ParsedContract(kind="proto", name=name, spec=spec, operations=ordered)


def _slice_block(text: str, open_at: int) -> str | None:
    depth = 0
    for index in range(open_at, len(text)):
        char = text[index]
        if char == "{":
            depth += 1
        elif char == "}":
            depth -= 1
            if depth == 0:
                return text[open_at + 1 : index]
    return None


def _plain(value: object) -> object:
    if value is None or isinstance(value, str):
        return value
    if isinstance(value, bool):
        return value
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        return value
    if isinstance(value, dict):
        return {str(key): _plain(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_plain(item) for item in value]
    return str(value)


def _inside(root: Path, path: Path) -> bool:
    try:
        path.resolve().relative_to(root.resolve())
    except (OSError, ValueError):
        return False
    return True
