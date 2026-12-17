"""Шаг documentation. Синтаксис Mermaid не проверяется."""

from __future__ import annotations

import hashlib
from typing import Protocol

from daas_analyzer.domain.models import JobCheckpoint, SectionRecord


class SectionWriter(Protocol):
    """Запись раздела. Ошибку Mermaid не получает."""

    def save_section(self, section: SectionRecord) -> None: ...


def save_documentation_section(
    job: JobCheckpoint,
    writer: SectionWriter,
    *,
    service_id: str,
    slug: str,
    title: str,
    body_md: str,
    commit_sha: str,
    source: str = "init",
) -> JobCheckpoint:
    """Сохраняет body_md как есть. Блок mermaid с ошибкой синтаксиса остаётся."""

    digest = hashlib.sha256(body_md.encode("utf-8")).hexdigest()
    writer.save_section(
        SectionRecord(
            service_id=service_id,
            slug=slug,
            title=title,
            body_md=body_md,
            body_hash=digest,
            commit_sha=commit_sha,
            source=source,
        )
    )
    return job
