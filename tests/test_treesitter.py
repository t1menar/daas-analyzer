"""Экстракторы tree-sitter: шесть языков, unparsed и битые файлы.

Полный сценарий AC-ANALYZER-003 (шаг api и вход LLM) принадлежит T-AN-009.
Здесь проверяется слой фактов, из которого этот шаг потом читает code_path.
"""

from __future__ import annotations

import json
from io import StringIO
from pathlib import Path

import pytest

from daas_analyzer.log import configure_logging
from daas_analyzer.parsers.treesitter import (
    SIGNATURE_LIMIT,
    UNPARSED_LINE_LIMIT,
    SourceExtract,
    SourceSymbol,
    extract_source,
)

SECRET = "super-secret-value"


def _write(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")


def _line(text: str, needle: str) -> int:
    for index, line in enumerate(text.splitlines(), start=1):
        if needle in line:
            return index
    raise AssertionError(needle)


def _one(result: SourceExtract, **equals: object) -> SourceSymbol:
    found = [
        symbol
        for symbol in result.symbols
        if all(getattr(symbol, key) == value for key, value in equals.items())
    ]
    assert len(found) == 1, (
        equals,
        [(item.symbol, item.kind, item.structure) for item in result.symbols],
    )
    return found[0]


def test_limits_match_adr() -> None:
    assert UNPARSED_LINE_LIMIT == 400
    assert SIGNATURE_LIMIT == 500


def test_go_symbols_routes_and_grpc(tmp_path: Path) -> None:
    source = """\
package main

import (
    "net/http"
    "google.golang.org/grpc"
)

func Handle(w http.ResponseWriter, r *http.Request) {}

func (s *Server) Charge(ctx context.Context) error {
    return nil
}

func main() {
    http.HandleFunc("/v1/orders", Handle)
    http.Handle("/static/", http.FileServer(http.Dir(".")))
    gs := grpc.NewServer()
    pb.RegisterBillingServer(gs, &Server{})
}
"""
    _write(tmp_path / "main.go", source)
    result = extract_source(tmp_path)

    function = _one(result, symbol="Handle", kind="function")
    assert function.language == "go"
    assert function.structure == "function"
    assert function.path == "main.go"
    assert function.start_line == _line(source, "func Handle")
    assert function.end_line == function.start_line
    assert function.signature == "func Handle(w http.ResponseWriter, r *http.Request)"
    assert "return" not in function.signature
    assert function.exported is False

    method = _one(result, symbol="Server.Charge", kind="method")
    assert method.structure == "method"
    assert method.signature == "func (s *Server) Charge(ctx context.Context) error"
    assert method.start_line == _line(source, "func (s *Server) Charge")
    assert source.splitlines()[method.end_line - 1].strip() == "}"
    assert "return nil" not in method.signature

    handle_func = _one(result, symbol="HandleFunc /v1/orders", kind="route")
    assert handle_func.structure == "http"
    assert handle_func.start_line == _line(source, 'http.HandleFunc("/v1/orders"')
    assert "/v1/orders" in handle_func.signature
    assert "\n" not in handle_func.signature

    static = _one(result, symbol="Handle /static/", kind="route")
    assert static.structure == "http"
    assert all("FileServer" not in symbol.symbol for symbol in result.symbols)

    server = _one(result, symbol="grpc.NewServer", kind="call")
    assert server.structure == "grpc"
    register = _one(result, symbol="pb.RegisterBillingServer", kind="call")
    assert register.structure == "grpc"
    assert result.unparsed == ()


def test_go_gin_and_echo_are_distinct(tmp_path: Path) -> None:
    gin = """\
package ginapi

import "github.com/gin-gonic/gin"

func routes() {
    r.GET("/v1/items", nil)
    r.POST("/v1/items", nil)
}
"""
    echo = """\
package echoapi

import "github.com/labstack/echo/v4"

func routes() {
    e.PUT("/v1/items/:id", nil)
}
"""
    both = """\
package both

import (
    "github.com/gin-gonic/gin"
    "github.com/labstack/echo/v4"
)

func routes() {
    r.DELETE("/shared", nil)
}
"""
    plain = """\
package plain

func routes() {
    r.GET("/not-a-framework", nil)
}
"""
    _write(tmp_path / "gin.go", gin)
    _write(tmp_path / "echo.go", echo)
    _write(tmp_path / "both.go", both)
    _write(tmp_path / "plain.go", plain)
    result = extract_source(tmp_path)

    assert _one(result, path="gin.go", symbol="GET /v1/items").structure == "gin"
    assert _one(result, path="gin.go", symbol="POST /v1/items").structure == "gin"
    assert _one(result, path="echo.go", symbol="PUT /v1/items/:id").structure == "echo"
    assert _one(result, path="both.go", symbol="DELETE /shared").structure == "route"
    assert all(symbol.path != "plain.go" or symbol.kind != "route" for symbol in result.symbols)


def test_go_http_alias_dot_import_and_version_suffix(tmp_path: Path) -> None:
    source = """\
package main

import (
    h "net/http"
    . "net/http"
    "example.com/net/http/v2"
)

func main() {
    h.HandleFunc("/alias", nil)
    HandleFunc("/dot", nil)
    http.HandleFunc("/versioned", nil)
}
"""
    _write(tmp_path / "alias.go", source)
    result = extract_source(tmp_path)
    assert _one(result, symbol="HandleFunc /alias").structure == "http"
    assert _one(result, symbol="HandleFunc /dot").structure == "http"
    assert _one(result, symbol="HandleFunc /versioned").structure == "http"


def test_go_raw_string_and_multiline_signature(tmp_path: Path) -> None:
    source = """\
package main

import "net/http"

func Split(
    a int,
    b int,
) {
    return
}

func main() {
    http.HandleFunc(`/v1/raw`, nil)
}
"""
    _write(tmp_path / "raw.go", source)
    result = extract_source(tmp_path)
    split = _one(result, symbol="Split")
    assert split.signature == "func Split( a int, b int, )"
    assert "return" not in split.signature
    assert _one(result, symbol="HandleFunc /v1/raw").structure == "http"


def test_go_syntax_error_keeps_sibling_symbol(tmp_path: Path) -> None:
    source = """\
package main

func Good() {}

func Bad( {
"""
    _write(tmp_path / "broken.go", source)
    result = extract_source(tmp_path)
    assert _one(result, symbol="Good", kind="function").signature == "func Good()"
    assert all(symbol.symbol != "Bad" for symbol in result.symbols)
    assert result.unparsed == ()


def test_go_without_declarations_is_parsed(tmp_path: Path) -> None:
    _write(tmp_path / "empty.go", "package main\n")
    _write(tmp_path / "blank.go", "")
    result = extract_source(tmp_path)
    assert result.symbols == ()
    assert result.unparsed == ()


def test_java_classes_methods_and_spring(tmp_path: Path) -> None:
    source = """\
package demo;

@RestController
public class OrderController {
    @GetMapping("/v1/orders")
    public List list() { return null; }

    @PostMapping(path = "/v1/orders")
    public Order create(Order order) { return order; }

    @RequestMapping(value = "/v1/legacy", method = RequestMethod.PUT)
    public void legacy() {}

    @GetMapping({"/a", "/b"})
    public void multi() {}

    public void helper() {}
}
"""
    _write(tmp_path / "OrderController.java", source)
    result = extract_source(tmp_path)

    klass = _one(result, symbol="OrderController", kind="class")
    assert klass.language == "java"
    assert klass.structure == "class"
    assert klass.signature == "@RestController public class OrderController"
    assert "{" not in klass.signature

    listed = _one(result, symbol="OrderController.list", kind="method")
    assert listed.structure == "method"
    assert "@GetMapping" in listed.signature
    assert "return null" not in listed.signature
    assert _one(result, symbol="OrderController.helper", kind="method").structure == "method"

    get_route = _one(result, symbol="GET /v1/orders", kind="route")
    assert get_route.structure == "spring"
    assert get_route.start_line == _line(source, '@GetMapping("/v1/orders")')
    assert _one(result, symbol="POST /v1/orders").structure == "spring"
    assert _one(result, symbol="PUT /v1/legacy").structure == "spring"
    assert _one(result, symbol="GET /a").structure == "spring"
    assert _one(result, symbol="GET /b").structure == "spring"
    assert all("RestController" not in symbol.symbol for symbol in result.symbols)
    assert result.unparsed == ()


def test_kotlin_functions_and_routing_annotations(tmp_path: Path) -> None:
    source = """\
package demo

@RestController
class OrderController {
    @GetMapping("/v1/orders")
    fun list(): List<Order> = emptyList()

    @PostMapping(path = "/v1/orders")
    fun create(order: Order): Order = order

    @RequestMapping(value = "/v1/legacy", method = RequestMethod.PUT)
    fun legacy(): Int = 3
}

fun helper(x: Int, y: String = "a"): Int = x
"""
    _write(tmp_path / "OrderController.kt", source)
    _write(
        tmp_path / "script.kts",
        """\
@GetMapping("/script")
fun scripted(): Int = 1
""",
    )
    result = extract_source(tmp_path)

    klass = _one(result, path="OrderController.kt", symbol="OrderController", kind="class")
    assert klass.language == "kotlin"
    assert klass.structure == "class"

    listed = _one(result, symbol="OrderController.list", kind="method")
    assert listed.structure == "method"
    assert "fun list()" in listed.signature
    assert "emptyList" not in listed.signature
    assert _one(result, symbol="GET /v1/orders", path="OrderController.kt").structure == "spring"
    assert _one(result, symbol="POST /v1/orders").structure == "spring"
    assert _one(result, symbol="PUT /v1/legacy").structure == "spring"

    helper = _one(result, symbol="helper", kind="function")
    assert helper.language == "kotlin"
    assert helper.structure == "function"
    assert helper.signature.startswith("fun helper(")
    assert " = x" not in helper.signature

    scripted = _one(result, path="script.kts", symbol="scripted")
    assert scripted.language == "kotlin"
    assert _one(result, path="script.kts", symbol="GET /script").structure == "spring"


def test_python_flask_fastapi_and_structures(tmp_path: Path) -> None:
    flask_source = """\
from flask import Flask

app = Flask(__name__)

@app.route("/v1/orders", methods=["POST", "PUT"])
def create_order(name: str) -> str:
    return name

@app.route("/health")
def health():
    return "ok"

@staticmethod
def ignored(value):
    return value

class Order:
    def save(self, db):
        return db

def outer():
    def inner():
        return 1
"""
    fastapi_source = """\
from fastapi import FastAPI

@api.get("/v1/items")
async def list_items():
    return []

@api.api_route("/v1/mixed", methods=["DELETE"])
def mixed():
    return None
"""
    ambiguous = """\
@app.get("/ambiguous")
def ambiguous():
    return None
"""
    _write(tmp_path / "flask_app.py", flask_source)
    _write(tmp_path / "fastapi_app.py", fastapi_source)
    _write(tmp_path / "ambiguous.py", ambiguous)
    result = extract_source(tmp_path)

    created = _one(result, path="flask_app.py", symbol="create_order", kind="function")
    assert created.language == "python"
    assert created.structure == "function"
    assert created.signature == "def create_order(name: str) -> str:"
    assert created.start_line == _line(flask_source, "def create_order")
    post = _one(result, path="flask_app.py", symbol="POST /v1/orders", kind="route")
    put = _one(result, path="flask_app.py", symbol="PUT /v1/orders", kind="route")
    assert post.structure == "flask"
    assert put.structure == "flask"
    assert post.start_line == _line(flask_source, "@app.route")
    assert _one(result, symbol="GET /health").structure == "flask"

    assert _one(result, symbol="Order", kind="class").structure == "class"
    assert _one(result, symbol="Order.save", kind="method").structure == "method"
    assert _one(result, symbol="inner", kind="function").structure == "function"
    assert all(symbol.symbol != "save" for symbol in result.symbols)
    ignored = _one(result, symbol="ignored", kind="function")
    assert ignored.signature == "def ignored(value):"
    assert all(
        symbol.kind != "route" or symbol.start_line != ignored.start_line
        for symbol in result.symbols
    )

    listed = _one(result, path="fastapi_app.py", symbol="list_items")
    assert listed.signature == "async def list_items():"
    assert _one(result, symbol="GET /v1/items").structure == "fastapi"
    assert _one(result, symbol="DELETE /v1/mixed").structure == "fastapi"
    assert _one(result, path="ambiguous.py", symbol="GET /ambiguous").structure == "route"


def test_typescript_exports_types_fetch_and_axios(tmp_path: Path) -> None:
    source = """\
export function createOrder(body: Order): Promise<Order> {
  return Promise.resolve(body);
}

export const list = async (): Promise<Item[]> => {
  return [];
};

function hidden(x: number): number {
  return x;
}

export class Service {
  method(id: string): void {}
}

export interface Order {
  id: string;
}

export type Id = string;

fetch("https://inventory:8080/v1/reservations");
axios.get<User>("http://billing:8080/v1/charge");
"""
    tsx = """\
export function Button(): JSX.Element {
  return <button />;
}
"""
    _write(tmp_path / "api.ts", source)
    _write(tmp_path / "view.tsx", tsx)
    result = extract_source(tmp_path)

    created = _one(result, path="api.ts", symbol="createOrder", kind="function")
    assert created.language == "typescript"
    assert created.exported is True
    assert ": Order" in created.signature
    assert ": Promise<Order>" in created.signature
    assert "return" not in created.signature

    listed = _one(result, path="api.ts", symbol="list", kind="function")
    assert listed.exported is True
    assert "Promise<Item[]>" in listed.signature
    assert "return" not in listed.signature

    hidden = _one(result, symbol="hidden", kind="function")
    assert hidden.exported is False
    assert ": number" in hidden.signature

    assert _one(result, symbol="Service", kind="class").exported is True
    method = _one(result, symbol="Service.method", kind="method")
    assert method.exported is False
    assert ": string" in method.signature

    fetched = _one(result, structure="fetch", kind="call")
    assert fetched.symbol == "fetch https://inventory:8080/v1/reservations"
    charged = _one(result, structure="axios", kind="call")
    assert charged.symbol == "axios.get http://billing:8080/v1/charge"
    assert all(
        symbol.symbol not in {"Order", "Id"} or symbol.kind == "class" for symbol in result.symbols
    )
    assert all(symbol.kind != "class" or symbol.symbol != "Order" for symbol in result.symbols)

    button = _one(result, path="view.tsx", symbol="Button")
    assert button.language == "tsx"
    assert button.exported is True
    assert result.unparsed == ()


def test_javascript_exports_without_types(tmp_path: Path) -> None:
    source = """\
export function createOrder(body) {
  return body;
}

export const list = async () => {
  return [];
};

function hidden() {}

export class Service {
  method(id) {}
}

export { hidden, list as items };

fetch("https://inventory:8080/v1/reservations", { method: "POST" });
axios.post("/local");
window.fetch(`https://inventory:8080/v1/raw`);
module.exports = { createOrder };
"""
    jsx = """\
export function Button() {
  return <button />;
}
"""
    _write(tmp_path / "api.js", source)
    _write(tmp_path / "view.jsx", jsx)
    _write(tmp_path / "extra.mjs", "export function extra(value) { return value; }\n")
    result = extract_source(tmp_path)

    created = _one(result, path="api.js", symbol="createOrder", kind="function")
    assert created.language == "javascript"
    assert created.exported is True
    assert created.signature == "function createOrder(body)"
    assert ":" not in created.signature

    listed = _one(result, path="api.js", symbol="list")
    assert listed.exported is True
    assert ":" not in listed.signature
    assert _one(result, symbol="hidden", kind="function").exported is False
    assert _one(result, symbol="Service.method", kind="method").signature.startswith("method(id)")
    assert _one(result, symbol="items", kind="export").structure == "export"
    assert _one(result, symbol="hidden", kind="export").structure == "export"
    assert _one(result, symbol="createOrder", kind="export").structure == "export"

    fetched = _one(result, symbol="fetch https://inventory:8080/v1/reservations")
    assert fetched.structure == "fetch"
    assert _one(result, symbol="fetch https://inventory:8080/v1/raw").structure == "fetch"
    assert _one(result, symbol="axios.post /local").structure == "axios"

    assert _one(result, path="view.jsx", symbol="Button").language == "javascript"
    extra = _one(result, path="extra.mjs", symbol="extra")
    assert extra.language == "javascript"
    assert extra.exported is True


def test_go_route_and_rust_file_split_like_analyzer_003(tmp_path: Path) -> None:
    go_source = """\
package main

import "net/http"

func main() {
    http.HandleFunc("/v1/orders", nil)
}
"""
    _write(tmp_path / "main.go", go_source)
    _write(tmp_path / "example.rs", "fn main() {}\n")
    result = extract_source(tmp_path)

    route = _one(result, kind="route")
    assert route.path == "main.go"
    assert route.start_line == _line(go_source, "http.HandleFunc")
    assert route.end_line >= route.start_line
    facts = result.facts()
    assert facts[0]["path"] == "main.go"
    assert {"path", "start_line", "end_line", "symbol", "kind"} <= facts[0].keys()

    assert len(result.unparsed) == 1
    rust = result.unparsed[0]
    assert rust.path == "example.rs"
    assert rust.reason == "unsupported"
    assert rust.text == "fn main() {}\n"
    assert rust.truncated is False
    inputs = result.unparsed_inputs()
    assert inputs[0]["path"] == "example.rs"
    assert inputs[0]["text"] == rust.text


def test_unsupported_files_keep_truncated_text(tmp_path: Path) -> None:
    lines = [f"line-{index}\n" for index in range(1, 402)]
    _write(tmp_path / "notes.md", "".join(lines))
    _write(tmp_path / "exact.txt", "".join(f"row-{index}\n" for index in range(1, 401)))
    _write(tmp_path / "api/openapi.yaml", "openapi: 3.0.0\n")
    _write(tmp_path / "api/billing.proto", 'syntax = "proto3";\n')
    _write(tmp_path / "Program.cs", "var x = 1;\n")
    _write(tmp_path / "NOEXT", "plain\n")
    _write(tmp_path / "MAIN.GO", "package main\n")
    _write(tmp_path / "empty.rs", "")
    result = extract_source(tmp_path)

    assert result.symbols == ()
    by_path = {item.path: item for item in result.unparsed}
    notes = by_path["notes.md"]
    assert notes.reason == "unsupported"
    assert notes.truncated is True
    assert notes.text == "".join(lines[:UNPARSED_LINE_LIMIT])
    assert "line-401" not in notes.text
    assert by_path["exact.txt"].truncated is False
    assert by_path["exact.txt"].text.count("\n") == 400
    assert by_path["api/openapi.yaml"].text == "openapi: 3.0.0\n"
    assert by_path["api/billing.proto"].text == 'syntax = "proto3";\n'
    assert by_path["api/billing.proto"].reason == "unsupported"
    assert by_path["Program.cs"].reason == "unsupported"
    assert by_path["NOEXT"].reason == "unsupported"
    assert by_path["MAIN.GO"].reason == "unsupported"
    assert by_path["empty.rs"].text == ""
    assert by_path["empty.rs"].truncated is False
    assert [item.path for item in result.unparsed] == sorted(by_path)


def test_crlf_unparsed_text_is_preserved(tmp_path: Path) -> None:
    original = "one\r\ntwo\r\n"
    (tmp_path / "readme.rs").write_bytes(original.encode("utf-8"))
    result = extract_source(tmp_path)
    assert result.unparsed[0].text == original
    assert result.unparsed[0].truncated is False


def test_binary_and_invalid_utf8_are_unparsed_without_text(tmp_path: Path) -> None:
    (tmp_path / "main.go").write_bytes(b"package main\x00func main(){}\n")
    (tmp_path / "blob.bin").write_bytes(bytes(range(256)))
    (tmp_path / "bad.py").write_bytes(b"\xff\xfe not-utf8")
    good = "func Good() {}\n"
    _write(tmp_path / "good.go", "package main\n" + good)
    result = extract_source(tmp_path)

    assert _one(result, symbol="Good").path == "good.go"
    broken = {item.path: item for item in result.unparsed}
    assert set(broken) == {"main.go", "blob.bin", "bad.py"}
    assert all(item.reason == "binary" for item in broken.values())
    assert all(item.text == "" for item in broken.values())
    assert all(item.truncated is False for item in broken.values())
    assert SECRET not in "".join(item.text for item in result.unparsed)


def test_syntax_without_symbols_is_unparsed(tmp_path: Path) -> None:
    _write(tmp_path / "broken.py", "((((\n")
    result = extract_source(tmp_path)
    assert result.symbols == ()
    assert len(result.unparsed) == 1
    broken = result.unparsed[0]
    assert broken.reason == "syntax"
    assert broken.path == "broken.py"
    assert broken.text == "((((\n"
    assert broken.truncated is False


def test_repository_paths_skip_git_and_sort(tmp_path: Path) -> None:
    _write(tmp_path / "src" / "main.go", "package main\nfunc FromSrc() {}\n")
    _write(tmp_path / ".git" / "secret.go", "package secret\nfunc FromGit() {}\n")
    _write(tmp_path / "путь" / "main.go", "package main\nfunc FromUnicode() {}\n")
    result = extract_source(tmp_path)
    paths = [symbol.path for symbol in result.symbols]
    assert paths == sorted(paths)
    assert "src/main.go" in paths
    assert "путь/main.go" in paths
    assert all(".git" not in path for path in paths)
    assert all(symbol.symbol != "FromGit" for symbol in result.symbols)


def test_single_file_uses_its_name(tmp_path: Path) -> None:
    path = tmp_path / "nested" / "main.go"
    _write(path, "package main\nfunc Only() {}\n")
    result = extract_source(path)
    assert _one(result, symbol="Only").path == "main.go"


def test_missing_path_raises(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError):
        extract_source(tmp_path / "missing")


def test_broken_symlink_is_unreadable(tmp_path: Path) -> None:
    (tmp_path / "main.go").symlink_to(tmp_path / "absent.go")
    result = extract_source(tmp_path)
    assert result.symbols == ()
    assert result.unparsed[0].path == "main.go"
    assert result.unparsed[0].reason == "unreadable"
    assert result.unparsed[0].text == ""


def test_long_signature_is_bounded(tmp_path: Path) -> None:
    source = "package main\nfunc Long(" + ("a" * 600) + " int) {}\n"
    _write(tmp_path / "long.go", source)
    result = extract_source(tmp_path)
    signature = _one(result, symbol="Long").signature
    assert len(signature) == SIGNATURE_LIMIT
    assert signature.endswith("...")
    assert "\n" not in signature


def test_second_extract_matches_and_log_hides_source(tmp_path: Path) -> None:
    source = f"""\
package main

import "net/http"

// {SECRET}
func Good() {{
    _ = "{SECRET}"
}}

func main() {{
    http.HandleFunc("/v1/orders", Good)
}}
"""
    _write(tmp_path / "main.go", source)
    _write(tmp_path / "example.rs", f"fn leak() {{ /* {SECRET} */ }}\n")
    first = extract_source(tmp_path)
    second = extract_source(tmp_path)
    assert first == second

    buffer = StringIO()
    configure_logging("info", stream=buffer)
    extract_source(tmp_path)
    raw = buffer.getvalue()
    assert SECRET not in raw
    assert "example.rs" not in raw
    assert "/v1/orders" not in raw
    lines = [line for line in raw.splitlines() if line.strip()]
    assert len(lines) == 1
    payload = json.loads(lines[0])
    assert payload["service"] == "daas-analyzer"
    assert payload["level"] == "info"
    assert payload["msg"] == "Исходники разобраны"
    assert payload["event_type"] == "source_extract"
    assert payload["symbol_count"] == len(first.symbols)
    assert payload["unparsed_count"] == 1
    assert "text" not in payload
    assert "signature" not in payload


def test_nested_function_inside_method_stays_function(tmp_path: Path) -> None:
    _write(
        tmp_path / "order.py",
        """\
class Order:
    def save(self):
        def inner():
            return 1
""",
    )
    result = extract_source(tmp_path)
    assert _one(result, symbol="Order.save", kind="method").structure == "method"
    inner = _one(result, symbol="inner", kind="function")
    assert inner.structure == "function"
    assert all(symbol.symbol != "Order.inner" for symbol in result.symbols)


def test_import_statements_choose_python_framework(tmp_path: Path) -> None:
    _write(
        tmp_path / "fast.py",
        """\
import fastapi as fa

@app.get("/aliased")
def aliased():
    return None
""",
    )
    _write(
        tmp_path / "flask_get.py",
        """\
import flask

@app.get("/flask-get")
def flask_get():
    return None
""",
    )
    _write(
        tmp_path / "both.py",
        """\
import flask
import fastapi

@app.get("/both")
def both():
    return None
""",
    )
    result = extract_source(tmp_path)
    assert _one(result, symbol="GET /aliased").structure == "fastapi"
    assert _one(result, symbol="GET /flask-get").structure == "flask"
    assert _one(result, symbol="GET /both").structure == "route"


def test_grpc_dial_axios_call_and_export_pair(tmp_path: Path) -> None:
    _write(
        tmp_path / "dial.go",
        """\
package main

import (
    "fmt"
    "google.golang.org/grpc"
)

func main() {
    fmt.Println("billing:9090")
    grpc.Dial("billing:9090")
}
""",
    )
    _write(
        tmp_path / "client.js",
        """\
axios("http://billing:8080/v1/charge");
module.exports = { renamed: createOrder };
""",
    )
    _write(
        tmp_path / "plain.cjs",
        "function local() { return 1; }\n",
    )
    java = """\
package demo;

public class Plain {
    @RequestMapping("/plain")
    public void plain() {}
}
"""
    _write(tmp_path / "Plain.java", java)
    result = extract_source(tmp_path)
    assert _one(result, symbol="grpc.Dial", kind="call").structure == "grpc"
    assert all(symbol.symbol != "Println" for symbol in result.symbols)
    assert _one(result, symbol="axios http://billing:8080/v1/charge").structure == "axios"
    assert _one(result, symbol="renamed", kind="export").structure == "export"
    assert _one(result, path="plain.cjs", symbol="local").language == "javascript"
    plain = _one(result, symbol="ANY /plain", kind="route")
    assert plain.structure == "spring"
    assert plain.start_line == _line(java, "@RequestMapping")


def test_facts_do_not_drop_structure(tmp_path: Path) -> None:
    _write(tmp_path / "main.go", "package main\nfunc Good() {}\n")
    fact = extract_source(tmp_path).facts()[0]
    assert fact["language"] == "go"
    assert fact["structure"] == "function"
    assert fact["kind"] == "function"
    assert fact["exported"] is False
