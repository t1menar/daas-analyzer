"""Запись точек в Qdrant."""

from __future__ import annotations

from collections.abc import Sequence
from typing import Protocol

from daas_analyzer.llm.client import LlmClient


class PointSink(Protocol):
    """Куда писать вектор. Вызов не происходит, если эмбеддинг отвергнут."""

    def upsert(self, point_id: str, vector: Sequence[float]) -> None:
        """Сохраняет одну точку."""


def write_embedding_point(
    client: LlmClient,
    text: str,
    point_id: str,
    sink: PointSink,
) -> None:
    """Считает вектор и пишет точку. Ошибка размерности точку не создает."""

    vector = client.embed(text)
    sink.upsert(point_id, vector)
