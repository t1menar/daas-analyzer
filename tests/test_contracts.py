"""Разбор OpenAPI, proto и AsyncAPI. Ошибка файла не роняет обход."""

from __future__ import annotations

from pathlib import Path

import pytest

from daas_analyzer.log import configure_logging
from daas_analyzer.parsers.contracts import extract_contracts

MARKER = "contract-body-marker"


@pytest.fixture(autouse=True)
def _bind_logs() -> None:
    configure_logging("info")


def test_openapi_proto_and_asyncapi_become_operations(tmp_path: Path) -> None:
    (tmp_path / "api").mkdir()
    (tmp_path / "api" / "openapi.yaml").write_text(
        f"""
openapi: 3.0.3
info:
  title: checkout
  description: {MARKER}
paths:
  /v1/orders:
    post:
      operationId: createOrder
    get:
      operationId: listOrders
  /health:
    head:
      operationId: health
""",
        encoding="utf-8",
    )
    (tmp_path / "api" / "billing.proto").write_text(
        """
syntax = "proto3";
package billing;
// rpc Hidden (A) returns (B);
service Billing {
  rpc Charge (ChargeRequest) returns (ChargeResponse);
  rpc Refund (RefundRequest) returns (RefundResponse);
}
""",
        encoding="utf-8",
    )
    (tmp_path / "asyncapi.yaml").write_text(
        """
asyncapi: "2.6.0"
channels:
  stock.reserved:
    address: stock.reserved
    publish:
      message:
        payload:
          type: string
    subscribe:
      message:
        payload:
          type: string
""",
        encoding="utf-8",
    )
    (tmp_path / "bus").mkdir()
    (tmp_path / "bus" / "asyncapi.json").write_text(
        """
{
  "asyncapi": "3.0.0",
  "channels": {
    "reserved": {"address": "stock.reserved"}
  },
  "operations": {
    "sendReserved": {
      "action": "send",
      "channel": {"$ref": "#/channels/reserved"}
    },
    "recvReserved": {
      "action": "receive",
      "channel": {"$ref": "#/channels/reserved"}
    }
  }
}
""",
        encoding="utf-8",
    )
    result = extract_contracts(tmp_path)
    by_name = {item.name: item for item in result.contracts}
    assert result.errors == ()
    orders = by_name["api/openapi.yaml"]
    assert orders.kind == "openapi"
    assert orders.spec["info"]["description"] == MARKER
    assert [(item.method, item.path_or_name) for item in orders.operations] == [
        ("GET", "/v1/orders"),
        ("HEAD", "/health"),
        ("POST", "/v1/orders"),
    ]
    proto = by_name["api/billing.proto"]
    assert proto.spec["package"] == "billing"
    assert proto.spec["services"] == [
        {"name": "Billing", "rpcs": ["Charge", "Refund"]},
    ]
    assert [item.method for item in proto.operations] == [
        "billing.Billing/Charge",
        "billing.Billing/Refund",
    ]
    broker = by_name["asyncapi.yaml"]
    assert [(item.method, item.path_or_name) for item in broker.operations] == [
        ("consume", "stock.reserved"),
        ("publish", "stock.reserved"),
    ]
    third = by_name["bus/asyncapi.json"]
    assert [(item.method, item.path_or_name) for item in third.operations] == [
        ("consume", "stock.reserved"),
        ("publish", "stock.reserved"),
    ]


def test_broken_contract_is_an_error_and_git_is_skipped(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    (tmp_path / "api").mkdir()
    (tmp_path / "api" / "openapi.yaml").write_text("openapi: [\n", encoding="utf-8")
    (tmp_path / "api" / "openapi.json").write_text("{", encoding="utf-8")
    (tmp_path / "notes.yaml").write_text("title: not-a-contract\n", encoding="utf-8")
    (tmp_path / "empty.proto").write_bytes(b"\x00\x01")
    (tmp_path / "broken.proto").write_text(
        'syntax = "proto3";\nservice Billing {\n  rpc Charge (A) returns (B);\n',
        encoding="utf-8",
    )
    (tmp_path / "plain.proto").write_text("not a service\n", encoding="utf-8")
    git = tmp_path / ".git" / "api"
    git.mkdir(parents=True)
    (git / "openapi.yaml").write_text(
        "openapi: 3.0.3\npaths:\n  /secret:\n    get: {}\n",
        encoding="utf-8",
    )
    result = extract_contracts(tmp_path)
    captured = capsys.readouterr().out
    reasons = {item.path: item.reason for item in result.errors}
    assert reasons["api/openapi.yaml"] == "YAML не разбирается"
    assert reasons["api/openapi.json"] == "JSON не разбирается"
    assert reasons["empty.proto"] == "файл не в UTF-8"
    assert reasons["broken.proto"] == "proto не разбирается"
    assert "notes.yaml" not in reasons
    assert all(".git" not in item.name for item in result.contracts)
    assert all(".git" not in item.path for item in result.errors)
    plain = next(item for item in result.contracts if item.name == "plain.proto")
    assert plain.operations == ()
    assert plain.spec["services"] == []
    assert MARKER not in captured
    assert "openapi: [" not in captured
    assert '"contract_count": 1' in captured
    assert '"parse_error_count": 4' in captured


def test_openapi_without_paths_is_still_a_contract(tmp_path: Path) -> None:
    (tmp_path / "openapi.yml").write_text(
        "openapi: 3.0.3\ninfo:\n  title: empty\n", encoding="utf-8"
    )
    result = extract_contracts(tmp_path)
    assert result.errors == ()
    assert result.contracts[0].kind == "openapi"
    assert result.contracts[0].operations == ()
    assert result.contracts[0].spec["info"]["title"] == "empty"


def test_named_file_without_spec_key_is_an_error(tmp_path: Path) -> None:
    (tmp_path / "openapi.yaml").write_text("title: checkout\n", encoding="utf-8")
    (tmp_path / "asyncapi.yaml").write_text("- just-a-list\n", encoding="utf-8")
    result = extract_contracts(tmp_path)
    reasons = {item.path: item.reason for item in result.errors}
    assert reasons == {
        "asyncapi.yaml": "это не спецификация AsyncAPI",
        "openapi.yaml": "это не спецификация OpenAPI",
    }
    assert result.contracts == ()


def test_missing_directory_raises(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError):
        extract_contracts(tmp_path / "missing")


def test_symlink_outside_the_root_is_not_read(tmp_path: Path) -> None:
    outside = tmp_path / "outside"
    outside.mkdir()
    (outside / "openapi.yaml").write_text(
        f"openapi: 3.0.3\ninfo:\n  title: {MARKER}\n",
        encoding="utf-8",
    )
    root = tmp_path / "repo"
    root.mkdir()
    (root / "openapi.yaml").symlink_to(outside / "openapi.yaml")
    result = extract_contracts(root)
    assert result.contracts == ()
    assert [item.reason for item in result.errors] == ["файл не читается"]
    assert all(MARKER not in item.reason for item in result.errors)
