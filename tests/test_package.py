"""Каркас пакета импортируется, домен не тянет драйверы."""

from __future__ import annotations

import ast
import importlib
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
BANNED_DOMAIN_IMPORTS = {"asyncpg", "httpx", "qdrant_client"}


def test_all_modules_import() -> None:
    for path in sorted(SRC.rglob("*.py")):
        relative = path.relative_to(SRC).with_suffix("")
        module_name = ".".join(relative.parts)
        importlib.import_module(module_name)


def test_domain_does_not_import_storage_drivers() -> None:
    domain = SRC / "daas_analyzer" / "domain"
    for path in sorted(domain.rglob("*.py")):
        tree = ast.parse(path.read_text(encoding="utf-8"))
        imported: set[str] = set()
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                imported.update(alias.name.split(".", 1)[0] for alias in node.names)
            elif isinstance(node, ast.ImportFrom) and node.module:
                imported.add(node.module.split(".", 1)[0])
        assert imported.isdisjoint(BANNED_DOMAIN_IMPORTS)
