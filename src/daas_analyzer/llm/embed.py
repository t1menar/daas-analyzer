"""Детерминированные dense и sparse эмбеддинги без сети.

Алгоритм общий с llm-mock и llm-bridge: сырой SHA-256, размерность 1024.
Текст перед хешем не обрезается. В лог попадает только длина текста.
"""

from __future__ import annotations

import hashlib
import math
import re
from collections.abc import Sequence
from dataclasses import dataclass

from daas_analyzer.log import get_logger

DENSE_DIM = 1024
SPARSE_MODULUS = 1000003
EMBEDDING_SOURCE = "det_v1"
_MIN_TOKEN_LEN = 2
# Токен: латиница, цифры, подчёркивание и кириллица U+0400-U+04FF.
_TOKEN_RE = re.compile(r"[A-Za-z0-9_\u0400-\u04FF]+")


@dataclass(frozen=True)
class SparseEmbedding:
    """Разреженный вектор. Индексы уникальны и идут по возрастанию."""

    indices: tuple[int, ...]
    values: tuple[float, ...]


@dataclass(frozen=True)
class DeterministicEmbedding:
    """Пара векторов одного текста. Источник det_v1."""

    dense: tuple[float, ...]
    sparse: SparseEmbedding


def l2_normalize(values: Sequence[float]) -> tuple[float, ...]:
    """Делит на L2-норму. Нулевая норма заменяется на 1.0 в первой компоненте."""

    norm = math.sqrt(sum(value * value for value in values))
    if norm == 0.0:
        if not values:
            return ()
        return (1.0, *([0.0] * (len(values) - 1)))
    return tuple(value / norm for value in values)


def deterministic_dense(text: str) -> tuple[float, ...]:
    """Dense 1024 из сырого SHA-256. Регистр и пробелы сохраняются."""

    digest = hashlib.sha256(text.encode("utf-8")).digest()
    blocks = bytearray()
    counter = 0
    while len(blocks) < DENSE_DIM * 4:
        blocks += hashlib.sha256(digest + counter.to_bytes(4, "big")).digest()
        counter += 1
    values: list[float] = []
    for index in range(DENSE_DIM):
        start = index * 4
        raw = int.from_bytes(blocks[start : start + 4], "big")
        values.append((raw / 2**32) * 2 - 1)
    return l2_normalize(values)


def deterministic_sparse(text: str) -> SparseEmbedding:
    """Индекс из первых 4 байт SHA-256, вес 1 + ln(1 + число вхождений)."""

    counts: dict[str, int] = {}
    for match in _TOKEN_RE.finditer(text):
        token = match.group(0).lower()
        if len(token) < _MIN_TOKEN_LEN:
            continue
        counts[token] = counts.get(token, 0) + 1
    weights: dict[int, float] = {}
    for token, count in counts.items():
        digest = hashlib.sha256(token.encode("utf-8")).digest()
        index = int.from_bytes(digest[:4], "big") % SPARSE_MODULUS
        weight = 1 + math.log(1 + count)
        weights[index] = weights.get(index, 0.0) + weight
    indices = tuple(sorted(weights))
    return SparseEmbedding(
        indices=indices,
        values=tuple(weights[index] for index in indices),
    )


def deterministic_embedding(text: str) -> DeterministicEmbedding:
    """Считает оба вектора локально. Сетевых вызовов нет."""

    dense = deterministic_dense(text)
    sparse = deterministic_sparse(text)
    get_logger().debug(
        "Посчитан детерминированный эмбеддинг",
        embedding_source=EMBEDDING_SOURCE,
        dense_dim=len(dense),
        sparse_count=len(sparse.indices),
        text_chars=len(text),
    )
    return DeterministicEmbedding(dense=dense, sparse=sparse)


def embedding_source_name(provider: str, bridge_mode: str) -> str:
    """Источник коллекции: bge_m3 для real и bridge remote, иначе det_v1."""

    if provider == "real":
        return "bge_m3"
    if provider == "bridge" and bridge_mode == "remote":
        return "bge_m3"
    return "det_v1"
