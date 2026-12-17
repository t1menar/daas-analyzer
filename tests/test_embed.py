"""AC-ANALYZER-016: детерминированные dense и sparse без сети."""

from __future__ import annotations

import ast
import json
import math
import socket
import urllib.request
from pathlib import Path

import pytest

from daas_analyzer.llm.embed import (
    DENSE_DIM,
    EMBEDDING_SOURCE,
    deterministic_dense,
    deterministic_embedding,
    deterministic_sparse,
    l2_normalize,
)
from daas_analyzer.log import configure_logging

ROOT = Path(__file__).resolve().parents[1]
_NETWORK_ROOTS = frozenset(
    {"socket", "http", "urllib", "httpx", "requests", "aiohttp", "httplib2", "websocket"}
)


@pytest.fixture(autouse=True)
def _quiet_logs() -> None:
    configure_logging("info")


def test_ac_analyzer_016_checkout_matches_spec_vector() -> None:
    fixture = json.loads((ROOT / "testdata" / "det_v1_checkout.json").read_text(encoding="utf-8"))
    assert fixture["text"] == "checkout"
    dense = deterministic_dense("checkout")
    sparse = deterministic_sparse("checkout")
    assert len(dense) == DENSE_DIM
    assert list(dense) == fixture["dense"]
    assert list(sparse.indices) == fixture["sparse_indices"]
    assert list(sparse.values) == fixture["sparse_values"]
    assert sparse.indices == (396962,)
    assert sparse.values == (1 + math.log(2),)


def test_dense_is_deterministic_unit_and_1024() -> None:
    first = deterministic_dense("checkout")
    assert first == deterministic_dense("checkout")
    assert len(first) == 1024
    norm = math.sqrt(sum(value * value for value in first))
    assert norm == pytest.approx(1.0, abs=1e-12)
    assert all(math.isfinite(value) and -1.0 <= value <= 1.0 for value in first)
    assert first != deterministic_dense("inventory")


def test_dense_does_not_trim_or_lowercase() -> None:
    base = deterministic_dense("checkout")
    assert deterministic_dense("Checkout") != base
    assert deterministic_dense(" checkout") != base
    assert deterministic_dense("checkout ") != base
    assert deterministic_dense("ж")[0] == 0.025098305699866336


def test_empty_text_is_normalized_1024() -> None:
    dense = deterministic_dense("")
    assert len(dense) == 1024
    norm = math.sqrt(sum(value * value for value in dense))
    assert norm == pytest.approx(1.0, abs=1e-12)
    assert dense[0] == 0.0353270997023956
    assert dense != deterministic_dense("checkout")


def test_l2_normalize_zero_vector_and_known_ratio() -> None:
    assert l2_normalize([0.0, 0.0, 0.0]) == (1.0, 0.0, 0.0)
    assert l2_normalize([]) == ()
    assert l2_normalize([3.0, 4.0]) == (0.6, 0.8)
    assert l2_normalize([-3.0, 4.0]) == (-0.6, 0.8)
    zero = l2_normalize([0.0] * 1024)
    assert zero[0] == 1.0
    assert set(zero[1:]) == {0.0}
    assert len(zero) == 1024


def test_sparse_folds_case_and_ignores_surrounding_spaces() -> None:
    base = deterministic_sparse("checkout")
    assert deterministic_sparse("Checkout") == base
    assert deterministic_sparse(" checkout ") == base
    assert deterministic_dense(" checkout ") != deterministic_dense("checkout")


def test_sparse_token_boundaries() -> None:
    assert deterministic_sparse("a b я").indices == ()
    assert deterministic_sparse("ab").indices == (383112,)
    assert deterministic_sparse("foo-bar") == deterministic_sparse("foo bar")
    assert deterministic_sparse("foo_bar").indices == (406471,)
    assert deterministic_sparse("foo_bar") != deterministic_sparse("foo bar")
    assert deterministic_sparse("helloПривет").indices == (400572,)
    assert deterministic_sparse("ёж").indices == (625502,)
    folded = deterministic_sparse("Ёж ёж")
    assert folded.indices == (625502,)
    assert folded.values == (1 + math.log(3),)
    pair = deterministic_sparse("Заказ заказа")
    assert pair.indices == (188189, 959104)
    assert pair.values == (1 + math.log(2), 1 + math.log(2))


def test_sparse_sums_repeated_tokens_and_colliding_indices() -> None:
    repeated = deterministic_sparse("foo bar foo")
    assert repeated.indices == (405752, 731839)
    assert repeated.values == (1 + math.log(2), 1 + math.log(3))
    same = deterministic_sparse("checkout checkout")
    assert same.indices == (396962,)
    assert same.values == (1 + math.log(1 + 2),)
    # t00574 и t01087 попадают в один индекс 625732, веса суммируются.
    collided = deterministic_sparse("t00574 t01087")
    assert collided.indices == (625732,)
    assert collided.values == ((1 + math.log(2)) + (1 + math.log(2)),)
    sentence = deterministic_sparse("Оплата заказа checkout идет через billing-api")
    assert list(sentence.indices) == sorted(set(sentence.indices))
    assert len(sentence.indices) == len(sentence.values)
    assert all(value > 0 for value in sentence.values)


def test_embedding_pairs_dense_and_sparse() -> None:
    embedding = deterministic_embedding("checkout")
    assert len(embedding.dense) == 1024
    assert embedding.dense == deterministic_dense("checkout")
    assert embedding.sparse == deterministic_sparse("checkout")
    assert embedding == deterministic_embedding("checkout")


def test_calculation_does_not_use_network(monkeypatch: pytest.MonkeyPatch) -> None:
    def fail(*_args: object, **_kwargs: object) -> None:
        raise AssertionError("сетевой вызов")

    monkeypatch.setattr(socket.socket, "connect", fail)
    monkeypatch.setattr(socket.socket, "connect_ex", fail)
    monkeypatch.setattr(socket, "create_connection", fail)
    monkeypatch.setattr(urllib.request, "urlopen", fail)
    embedding = deterministic_embedding("checkout")
    dense = deterministic_dense("Заказ")
    sparse = deterministic_sparse("Заказ заказа")
    assert len(embedding.dense) == 1024
    assert len(dense) == 1024
    assert sparse.indices == (188189, 959104)


def test_embed_module_has_no_network_imports() -> None:
    path = ROOT / "src" / "daas_analyzer" / "llm" / "embed.py"
    tree = ast.parse(path.read_text(encoding="utf-8"))
    imported: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imported.update(alias.name.split(".", 1)[0] for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module:
            imported.add(node.module.split(".", 1)[0])
    assert imported.isdisjoint(_NETWORK_ROOTS)
    source = path.read_text(encoding="utf-8")
    assert "http://" not in source
    assert "https://" not in source


def test_debug_log_has_structure_and_omits_text(
    capsys: pytest.CaptureFixture[str],
) -> None:
    text = "секретныйфрагмент"
    configure_logging("info")
    deterministic_embedding(text)
    assert capsys.readouterr().out == ""
    configure_logging("debug")
    deterministic_embedding(text)
    line = capsys.readouterr().out.strip()
    assert text not in line
    data = json.loads(line)
    assert list(data)[:4] == ["ts", "level", "service", "msg"]
    assert data["level"] == "debug"
    assert data["service"] == "daas-analyzer"
    assert data["msg"] == "Посчитан детерминированный эмбеддинг"
    assert data["embedding_source"] == EMBEDDING_SOURCE
    assert data["dense_dim"] == 1024
    assert data["text_chars"] == len(text)
    assert data["sparse_count"] == len(deterministic_sparse(text).indices)
    assert "embedding" not in data
