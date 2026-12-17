"""UUIDv5 точки чанка. Текст и content_hash в имя не входят."""

from __future__ import annotations

import hashlib
from uuid import UUID, uuid5

CHUNK_NAMESPACE = UUID("11111111-2222-3333-4444-555555555555")
CHUNK_TEXT_MAX = 4000


def chunk_point_id(kind: str, service_id: str, stable_key: str) -> str:
    """Идентификатор doc_chunk и точки Qdrant. Повтор того же ключа даёт тот же UUID."""

    if kind not in {"doc", "code"}:
        raise ValueError("Вид чанка должен быть doc или code")
    return str(uuid5(CHUNK_NAMESPACE, f"{kind}:{service_id}:{stable_key}"))


def content_hash(text: str) -> str:
    """SHA-256 UTF-8 текста чанка, 64 hex-символа."""

    return hashlib.sha256(text.encode("utf-8")).hexdigest()
