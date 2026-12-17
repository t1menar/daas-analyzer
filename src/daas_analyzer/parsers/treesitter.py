"""Извлечение символов tree-sitter для шести языков.

Go, Java, Kotlin, Python, TypeScript и JavaScript отдают функции, методы,
классы, маршруты и вызовы каркасов из ADR-0008. Файл другого расширения,
бинарный файл и текст, в котором из-за синтаксической ошибки не осталось
ни одного символа, попадают в unparsed. Текст unparsed обрезается до 400
строк. Содержимое файла в лог не пишется.

Полный сценарий AC-ANALYZER-003 закрывает T-AN-009. Этот модуль готовит
факты path, start_line, end_line, symbol и kind.
"""

from __future__ import annotations

import os
import re
from dataclasses import dataclass, field
from pathlib import Path

import tree_sitter_go
import tree_sitter_java
import tree_sitter_javascript
import tree_sitter_kotlin
import tree_sitter_python
import tree_sitter_typescript
from tree_sitter import Language, Node, Parser

from daas_analyzer.log import get_logger

UNPARSED_LINE_LIMIT = 400
SIGNATURE_LIMIT = 500

_SUFFIXES = {
    ".go": "go",
    ".py": "python",
    ".js": "javascript",
    ".mjs": "javascript",
    ".cjs": "javascript",
    ".jsx": "javascript",
    ".ts": "typescript",
    ".mts": "typescript",
    ".cts": "typescript",
    ".tsx": "tsx",
    ".java": "java",
    ".kt": "kotlin",
    ".kts": "kotlin",
}

_CLASS_TYPES = frozenset({"class_declaration", "class_definition"})
_FUNCTION_TYPES = frozenset(
    {
        "function_declaration",
        "function_definition",
        "method_declaration",
        "method_definition",
    }
)
_BOUND_VALUES = frozenset(
    {"arrow_function", "function", "function_expression", "function_definition"}
)
_BODY_TYPES = frozenset({"block", "statement_block", "class_body", "function_body"})
_STRING_TYPES = frozenset(
    {
        "string_content",
        "string_fragment",
        "interpreted_string_literal_content",
        "raw_string_literal_content",
    }
)
_CALL_TYPES = frozenset({"call_expression", "call"})
_NAME_TYPES = frozenset(
    {"identifier", "field_identifier", "property_identifier", "type_identifier"}
)
_PY_VERBS = frozenset({"get", "post", "put", "patch", "delete", "head", "options"})
_PY_ROUTES = _PY_VERBS | {"route", "api_route"}
_GO_VERBS = frozenset(
    {"GET", "POST", "PUT", "PATCH", "DELETE", "HEAD", "OPTIONS", "TRACE", "CONNECT"}
)
_GRPC_CALLS = frozenset({"NewServer", "Dial", "NewClient", "DialContext"})
_SPRING_VERBS = {
    "GetMapping": "GET",
    "PostMapping": "POST",
    "PutMapping": "PUT",
    "PatchMapping": "PATCH",
    "DeleteMapping": "DELETE",
}
_JS_LANGUAGES = frozenset({"javascript", "typescript", "tsx"})
_REQUEST_METHOD = re.compile(r"RequestMethod\.(GET|POST|PUT|PATCH|DELETE|HEAD|OPTIONS)")
_VERSION_SUFFIX = re.compile(r"v\d+")

_PARSER_CACHE: dict[str, Parser] | None = None


@dataclass(frozen=True)
class SourceSymbol:
    """Один символ или вызов каркаса. Строки с 1, end_line включительно."""

    path: str
    language: str
    kind: str
    symbol: str
    signature: str
    structure: str
    start_line: int
    end_line: int
    exported: bool


@dataclass(frozen=True)
class UnparsedFile:
    """Файл, который не стал набором символов tree-sitter."""

    path: str
    reason: str
    text: str
    truncated: bool


@dataclass(frozen=True)
class SourceExtract:
    """Символы и unparsed одного файла или каталога."""

    symbols: tuple[SourceSymbol, ...]
    unparsed: tuple[UnparsedFile, ...]

    def facts(self) -> tuple[dict[str, object], ...]:
        """Факты для шага api: обязательные поля и подпись со структурой."""

        return tuple(
            {
                "path": item.path,
                "start_line": item.start_line,
                "end_line": item.end_line,
                "symbol": item.symbol,
                "kind": item.kind,
                "signature": item.signature,
                "structure": item.structure,
                "language": item.language,
                "exported": item.exported,
            }
            for item in self.symbols
        )

    def unparsed_inputs(self) -> tuple[dict[str, object], ...]:
        """Список unparsed_files: путь и текст не длиннее 400 строк."""

        return tuple(
            {
                "path": item.path,
                "text": item.text,
                "reason": item.reason,
                "truncated": item.truncated,
            }
            for item in self.unparsed
        )


@dataclass
class _FileCtx:
    source: bytes
    path: str
    language: str
    symbols: list[SourceSymbol] = field(default_factory=list)
    frameworks: set[str] = field(default_factory=set)
    aliases: dict[str, str] = field(default_factory=dict)
    modules: set[str] = field(default_factory=set)
    dot_http: bool = False
    classes: list[str] = field(default_factory=list)
    exported: bool = False
    in_function: bool = False


def extract_source(root: Path) -> SourceExtract:
    """Разбирает файл или каталог. Каталог `.git` не читается."""

    if not root.exists():
        raise FileNotFoundError(root)
    symbols: list[SourceSymbol] = []
    unparsed: list[UnparsedFile] = []
    for path in _files(root):
        found, skipped = _read_file(root, path)
        symbols.extend(found)
        if skipped is not None:
            unparsed.append(skipped)
    symbols.sort(
        key=lambda item: (
            item.path,
            item.start_line,
            item.end_line,
            item.kind,
            item.symbol,
            item.structure,
        )
    )
    unparsed.sort(key=lambda item: item.path)
    result = SourceExtract(symbols=tuple(symbols), unparsed=tuple(unparsed))
    get_logger().info(
        "Исходники разобраны",
        event_type="source_extract",
        symbol_count=len(result.symbols),
        unparsed_count=len(result.unparsed),
    )
    return result


def _parsers() -> dict[str, Parser]:
    global _PARSER_CACHE
    if _PARSER_CACHE is None:
        _PARSER_CACHE = {
            "go": Parser(Language(tree_sitter_go.language())),
            "python": Parser(Language(tree_sitter_python.language())),
            "javascript": Parser(Language(tree_sitter_javascript.language())),
            "typescript": Parser(Language(tree_sitter_typescript.language_typescript())),
            "tsx": Parser(Language(tree_sitter_typescript.language_tsx())),
            "java": Parser(Language(tree_sitter_java.language())),
            "kotlin": Parser(Language(tree_sitter_kotlin.language())),
        }
    return _PARSER_CACHE


def _files(root: Path) -> list[Path]:
    if root.is_file():
        return [root]
    found: list[Path] = []
    for directory, dirnames, filenames in os.walk(root):
        dirnames[:] = [name for name in dirnames if name != ".git"]
        base = Path(directory)
        found.extend(base / name for name in filenames)
    return found


def _relative(root: Path, path: Path) -> str:
    if root.is_file():
        return path.name
    return path.relative_to(root).as_posix()


def _read_file(root: Path, path: Path) -> tuple[list[SourceSymbol], UnparsedFile | None]:
    relative = _relative(root, path)
    try:
        data = path.read_bytes()
    except OSError:
        return [], UnparsedFile(relative, "unreadable", "", False)
    if _is_binary(data):
        return [], UnparsedFile(relative, "binary", "", False)
    text = data.decode("utf-8")
    language = _SUFFIXES.get(path.suffix)
    if language is None:
        clipped, truncated = _truncate(text)
        return [], UnparsedFile(relative, "unsupported", clipped, truncated)
    try:
        tree = _parsers()[language].parse(data)
    except Exception:
        clipped, truncated = _truncate(text)
        return [], UnparsedFile(relative, "syntax", clipped, truncated)
    symbols = _symbols_of(language, relative, data, tree.root_node)
    if tree.root_node.has_error and not symbols:
        clipped, truncated = _truncate(text)
        return [], UnparsedFile(relative, "syntax", clipped, truncated)
    return symbols, None


def _is_binary(data: bytes) -> bool:
    if b"\x00" in data:
        return True
    try:
        data.decode("utf-8")
    except UnicodeDecodeError:
        return True
    return False


def _truncate(text: str) -> tuple[str, bool]:
    lines = text.splitlines(keepends=True)
    if len(lines) <= UNPARSED_LINE_LIMIT:
        return text, False
    return "".join(lines[:UNPARSED_LINE_LIMIT]), True


def _symbols_of(language: str, path: str, source: bytes, root: Node) -> list[SourceSymbol]:
    ctx = _FileCtx(source=source, path=path, language=language)
    if language == "go":
        _collect_go(ctx, root)
    elif language == "python":
        _collect_python(ctx, root)
    _walk(root, ctx)
    return ctx.symbols


def _collect_go(ctx: _FileCtx, node: Node) -> None:
    if node.type == "import_spec":
        path_node = node.child_by_field_name("path")
        if path_node is not None:
            raw = _unquote(_text(ctx.source, path_node))
            alias, normalized = _normalize_import(raw)
            framework = _go_framework(normalized)
            if framework is not None:
                ctx.frameworks.add(framework)
                name_node = node.child_by_field_name("name")
                if name_node is None:
                    ctx.aliases[alias] = framework
                elif name_node.type == "dot" or _text(ctx.source, name_node) == ".":
                    if framework == "http":
                        ctx.dot_http = True
                elif name_node.type != "blank_identifier":
                    ctx.aliases[_text(ctx.source, name_node)] = framework
    for child in node.children:
        _collect_go(ctx, child)


def _normalize_import(path: str) -> tuple[str, str]:
    """Последний сегмент vN не становится именем пакета: echo/v4 это echo."""

    parts = path.split("/")
    if len(parts) >= 2 and _VERSION_SUFFIX.fullmatch(parts[-1]):
        return parts[-2], "/".join(parts[:-1])
    return parts[-1], path


def _go_framework(path: str) -> str | None:
    if path == "net/http" or path.endswith("/net/http"):
        return "http"
    if "gin-gonic/gin" in path:
        return "gin"
    if "labstack/echo" in path:
        return "echo"
    if path == "google.golang.org/grpc" or path.endswith("/grpc"):
        return "grpc"
    return None


def _collect_python(ctx: _FileCtx, node: Node) -> None:
    if node.type == "import_from_statement":
        module = node.child_by_field_name("module_name")
        if module is not None:
            ctx.modules.add(_text(ctx.source, module).split(".")[0])
    elif node.type == "import_statement":
        for child in node.children:
            if child.type == "dotted_name":
                ctx.modules.add(_text(ctx.source, child).split(".")[0])
            elif child.type == "aliased_import":
                name = child.child_by_field_name("name")
                if name is not None:
                    ctx.modules.add(_text(ctx.source, name).split(".")[0])
    for child in node.children:
        _collect_python(ctx, child)


def _walk(node: Node, ctx: _FileCtx) -> None:
    if node.is_error or node.type == "ERROR":
        for child in node.children:
            _walk(child, ctx)
        return
    if node.type == "export_statement":
        _walk_export(node, ctx)
        return
    if node.type in _CLASS_TYPES:
        _walk_class(node, ctx)
        return
    if node.type in _FUNCTION_TYPES:
        _walk_function(node, ctx)
        return
    if node.type == "variable_declarator" and _walk_binding(node, ctx):
        return
    if node.type == "decorator":
        _emit_python_route(node, ctx)
    elif node.type in {"annotation", "marker_annotation"}:
        _emit_spring(node, ctx)
    elif node.type == "call_expression":
        _emit_call(node, ctx)
    elif node.type == "assignment_expression":
        _emit_assignment(node, ctx)
    for child in node.children:
        _walk(child, ctx)


def _walk_export(node: Node, ctx: _FileCtx) -> None:
    for child in node.children:
        if child.type == "export_clause":
            for spec in child.children:
                if spec.type != "export_specifier":
                    continue
                alias = spec.child_by_field_name("alias")
                name = spec.child_by_field_name("name")
                chosen = alias or name
                if chosen is not None:
                    _add(
                        ctx,
                        kind="export",
                        symbol=_text(ctx.source, chosen),
                        signature=_flat(ctx.source, spec),
                        structure="export",
                        node=spec,
                        exported=True,
                    )
        elif child.is_named:
            previous = ctx.exported
            ctx.exported = True
            _walk(child, ctx)
            ctx.exported = previous


def _walk_class(node: Node, ctx: _FileCtx) -> None:
    name = _decl_name(ctx.source, node)
    if name:
        _add(
            ctx,
            kind="class",
            symbol=name,
            signature=_signature(ctx.source, node),
            structure="class",
            node=node,
        )
        ctx.classes.append(name)
    previous_exported = ctx.exported
    previous_in_function = ctx.in_function
    ctx.exported = False
    ctx.in_function = False
    for child in node.children:
        _walk(child, ctx)
    ctx.exported = previous_exported
    ctx.in_function = previous_in_function
    if name:
        ctx.classes.pop()


def _walk_function(node: Node, ctx: _FileCtx) -> None:
    name = _decl_name(ctx.source, node)
    if name:
        if node.type == "method_declaration" and ctx.language == "go":
            receiver = _go_receiver(ctx.source, node)
            symbol = f"{receiver}.{name}" if receiver else name
            kind = "method"
        elif node.type == "method_definition" or (ctx.classes and not ctx.in_function):
            kind = "method"
            symbol = f"{ctx.classes[-1]}.{name}" if ctx.classes else name
        else:
            kind = "function"
            symbol = name
        _add(
            ctx,
            kind=kind,
            symbol=symbol,
            signature=_signature(ctx.source, node),
            structure="method" if kind == "method" else "function",
            node=node,
        )
    previous_exported = ctx.exported
    previous_in_function = ctx.in_function
    ctx.exported = False
    ctx.in_function = True
    for child in node.children:
        _walk(child, ctx)
    ctx.exported = previous_exported
    ctx.in_function = previous_in_function


def _walk_binding(node: Node, ctx: _FileCtx) -> bool:
    name_node = node.child_by_field_name("name")
    value = node.child_by_field_name("value")
    if name_node is None or value is None or value.type not in _BOUND_VALUES:
        return False
    name = _text(ctx.source, name_node)
    if not name:
        return False
    _add(
        ctx,
        kind="function",
        symbol=name,
        signature=_signature(ctx.source, node),
        structure="function",
        node=node,
    )
    previous = ctx.exported
    ctx.exported = False
    for child in value.children:
        _walk(child, ctx)
    ctx.exported = previous
    return True


def _emit_python_route(node: Node, ctx: _FileCtx) -> None:
    if ctx.language != "python":
        return
    call = next((child for child in node.children if child.type == "call"), None)
    if call is None:
        return
    func = call.child_by_field_name("function")
    if func is None or func.type != "attribute":
        return
    attr_node = func.child_by_field_name("attribute")
    if attr_node is None:
        return
    attr = _text(ctx.source, attr_node)
    if attr not in _PY_ROUTES:
        return
    arguments = call.child_by_field_name("arguments")
    paths = _positional_strings(ctx.source, arguments) if arguments is not None else []
    if not paths:
        paths = [""]
    if attr in _PY_VERBS:
        methods = [attr.upper()]
    else:
        methods = _keyword_strings(ctx.source, arguments, "methods") or ["GET"]
    structure = _python_structure(attr, ctx.modules)
    for method in methods:
        for route_path in paths:
            _add(
                ctx,
                kind="route",
                symbol=f"{method} {route_path}".strip(),
                signature=_flat(ctx.source, node),
                structure=structure,
                node=node,
                exported=False,
            )


def _python_structure(attr: str, modules: set[str]) -> str:
    if attr == "api_route":
        return "fastapi"
    if attr == "route":
        return "flask"
    has_fastapi = "fastapi" in modules
    has_flask = "flask" in modules
    if has_fastapi and not has_flask:
        return "fastapi"
    if has_flask and not has_fastapi:
        return "flask"
    return "route"


def _emit_spring(node: Node, ctx: _FileCtx) -> None:
    if ctx.language not in {"java", "kotlin"}:
        return
    name = _annotation_name(ctx.source, node)
    if name in _SPRING_VERBS:
        methods = [_SPRING_VERBS[name]]
    elif name == "RequestMapping":
        methods = _REQUEST_METHOD.findall(_text(ctx.source, node)) or ["ANY"]
    else:
        return
    paths = _strings_under(ctx.source, node) or [""]
    for method in methods:
        for route_path in paths:
            _add(
                ctx,
                kind="route",
                symbol=f"{method} {route_path}".strip(),
                signature=_flat(ctx.source, node),
                structure="spring",
                node=node,
                exported=False,
            )


def _annotation_name(source: bytes, node: Node) -> str:
    named = node.child_by_field_name("name")
    if named is not None:
        return _text(source, named)
    for child in node.children:
        if child.type == "constructor_invocation":
            for part in child.children:
                if part.type == "user_type":
                    return _text(source, part)
        elif child.type == "user_type":
            return _text(source, child)
    return ""


def _emit_call(node: Node, ctx: _FileCtx) -> None:
    if ctx.language == "go":
        _emit_go_call(node, ctx)
    elif ctx.language in _JS_LANGUAGES:
        _emit_js_call(node, ctx)


def _emit_go_call(node: Node, ctx: _FileCtx) -> None:
    operand, field = _callee(ctx.source, node)
    if field is None:
        return
    arguments = node.child_by_field_name("arguments")
    route_path = _first_string(ctx.source, arguments)
    if field in {"Handle", "HandleFunc"} and _is_http(ctx, operand):
        symbol = f"{field} {route_path}".strip()
        _add(
            ctx,
            kind="route",
            symbol=symbol,
            signature=_flat(ctx.source, node),
            structure="http",
            node=node,
            exported=False,
        )
        return
    if operand and ctx.aliases.get(operand) == "grpc" and field in _GRPC_CALLS:
        _add(
            ctx,
            kind="call",
            symbol=f"{operand}.{field}",
            signature=_flat(ctx.source, node),
            structure="grpc",
            node=node,
            exported=False,
        )
        return
    if field.startswith("Register") and field.endswith("Server"):
        prefix = f"{operand}." if operand else ""
        _add(
            ctx,
            kind="call",
            symbol=f"{prefix}{field}",
            signature=_flat(ctx.source, node),
            structure="grpc",
            node=node,
            exported=False,
        )
        return
    if field in _GO_VERBS and ({"gin", "echo"} & ctx.frameworks):
        if "gin" in ctx.frameworks and "echo" not in ctx.frameworks:
            structure = "gin"
        elif "echo" in ctx.frameworks and "gin" not in ctx.frameworks:
            structure = "echo"
        else:
            structure = "route"
        _add(
            ctx,
            kind="route",
            symbol=f"{field} {route_path}".strip(),
            signature=_flat(ctx.source, node),
            structure=structure,
            node=node,
            exported=False,
        )


def _is_http(ctx: _FileCtx, operand: str | None) -> bool:
    if operand is None:
        return ctx.dot_http
    return ctx.aliases.get(operand) == "http"


def _emit_js_call(node: Node, ctx: _FileCtx) -> None:
    operand, field = _callee(ctx.source, node)
    if field is None:
        return
    arguments = node.child_by_field_name("arguments")
    target = _first_string(ctx.source, arguments)
    if field == "fetch":
        _add(
            ctx,
            kind="call",
            symbol=f"fetch {target}".strip(),
            signature=_flat(ctx.source, node),
            structure="fetch",
            node=node,
            exported=False,
        )
        return
    if operand == "axios" or (operand is None and field == "axios"):
        label = "axios" if operand is None else f"axios.{field}"
        _add(
            ctx,
            kind="call",
            symbol=f"{label} {target}".strip(),
            signature=_flat(ctx.source, node),
            structure="axios",
            node=node,
            exported=False,
        )


def _emit_assignment(node: Node, ctx: _FileCtx) -> None:
    if ctx.language not in _JS_LANGUAGES:
        return
    left = node.child_by_field_name("left")
    right = node.child_by_field_name("right")
    if left is None or right is None or _text(ctx.source, left) != "module.exports":
        return
    if right.type != "object":
        return
    for child in right.children:
        if child.type in {"shorthand_property_identifier", "shorthand_property_identifier_pattern"}:
            symbol = _text(ctx.source, child)
        elif child.type == "pair":
            key = child.child_by_field_name("key")
            symbol = _text(ctx.source, key) if key is not None else ""
        else:
            continue
        symbol = symbol.strip("\"'`")
        if symbol:
            _add(
                ctx,
                kind="export",
                symbol=symbol,
                signature=_flat(ctx.source, node),
                structure="export",
                node=child,
                exported=True,
            )


def _callee(source: bytes, node: Node) -> tuple[str | None, str | None]:
    func = node.child_by_field_name("function")
    if func is None:
        return None, None
    if func.type == "identifier":
        return None, _text(source, func)
    if func.type in {"selector_expression", "member_expression"}:
        operand = func.child_by_field_name("operand")
        if operand is None:
            operand = func.child_by_field_name("object")
        field_node = func.child_by_field_name("field")
        if field_node is None:
            field_node = func.child_by_field_name("property")
        operand_text = _text(source, operand) if operand is not None else None
        field_text = _text(source, field_node) if field_node is not None else None
        return operand_text, field_text
    return None, None


def _go_receiver(source: bytes, node: Node) -> str:
    receiver = node.child_by_field_name("receiver")
    if receiver is None:
        return ""
    names: list[str] = []

    def walk(current: Node) -> None:
        if current.type == "type_identifier":
            names.append(_text(source, current))
        for child in current.children:
            walk(child)

    walk(receiver)
    return names[-1] if names else ""


def _add(
    ctx: _FileCtx,
    *,
    kind: str,
    symbol: str,
    signature: str,
    structure: str,
    node: Node,
    exported: bool | None = None,
) -> None:
    if not symbol:
        return
    start, end = _span(node)
    ctx.symbols.append(
        SourceSymbol(
            path=ctx.path,
            language=ctx.language,
            kind=kind,
            symbol=symbol,
            signature=signature,
            structure=structure,
            start_line=start,
            end_line=end,
            exported=ctx.exported if exported is None else exported,
        )
    )


def _span(node: Node) -> tuple[int, int]:
    start = node.start_point.row + 1
    end_row = node.end_point.row
    if node.end_point.column == 0 and end_row > node.start_point.row:
        end_row -= 1
    return start, end_row + 1


def _decl_name(source: bytes, node: Node) -> str:
    named = node.child_by_field_name("name")
    if named is not None and not named.is_error and not named.is_missing:
        return _text(source, named)
    for child in node.children:
        if child.type in _NAME_TYPES and not child.is_error:
            return _text(source, child)
    return ""


def _signature(source: bytes, node: Node) -> str:
    return _collapse(source[node.start_byte : _signature_end(node)].decode("utf-8"))


def _signature_end(node: Node) -> int:
    for child in node.children:
        if child.type in _BODY_TYPES:
            return child.start_byte
    for child in node.children:
        if child.type in _BOUND_VALUES:
            inner = _signature_end(child)
            if inner < child.end_byte:
                return inner
    return node.end_byte


def _flat(source: bytes, node: Node) -> str:
    return _collapse(_text(source, node))


def _collapse(text: str) -> str:
    collapsed = " ".join(text.split())
    if len(collapsed) <= SIGNATURE_LIMIT:
        return collapsed
    marker = "..."
    return collapsed[: SIGNATURE_LIMIT - len(marker)] + marker


def _text(source: bytes, node: Node) -> str:
    return source[node.start_byte : node.end_byte].decode("utf-8")


def _unquote(text: str) -> str:
    if len(text) >= 2 and text[0] == text[-1] and text[0] in {'"', "'", "`"}:
        return text[1:-1]
    return text


def _first_string(source: bytes, node: Node | None) -> str:
    if node is None:
        return ""
    found = _strings_under(source, node)
    return found[0] if found else ""


def _positional_strings(source: bytes, node: Node) -> list[str]:
    found: list[str] = []
    for child in node.children:
        if child.type == "keyword_argument":
            continue
        found.extend(_strings_under(source, child))
    return found


def _keyword_strings(source: bytes, node: Node | None, name: str) -> list[str]:
    if node is None:
        return []
    found: list[str] = []
    for child in node.children:
        if child.type != "keyword_argument":
            continue
        key = child.child_by_field_name("name")
        if key is None or _text(source, key) != name:
            continue
        value = child.child_by_field_name("value")
        if value is not None:
            found.extend(_strings_under(source, value))
    return [item.upper() for item in found if item]


def _strings_under(source: bytes, node: Node) -> list[str]:
    found: list[str] = []

    def walk(current: Node) -> None:
        if current is not node and current.type in _CALL_TYPES:
            return
        if current.type in _STRING_TYPES:
            found.append(_text(source, current))
            return
        for child in current.children:
            walk(child)

    walk(node)
    return found
