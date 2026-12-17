"""AC-ANALYZER-042: workflow CI и закрепление контракта."""

from __future__ import annotations

import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]

TREE_SITTER_PINS = (
    "tree-sitter==0.23.2",
    "tree-sitter-go==0.23.4",
    "tree-sitter-python==0.23.6",
    "tree-sitter-javascript==0.23.1",
    "tree-sitter-typescript==0.23.2",
    "tree-sitter-java==0.23.5",
    "tree-sitter-kotlin==1.0.0",
)

SPEC_COMMIT = "95d3278ab1b2dfa1509241699e6b233b986696ac"


def test_ci_workflow_has_lint_unit_and_both_platforms() -> None:
    text = (ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")
    assert "ruff format --check" in text
    assert "ruff check" in text
    assert "mypy" in text
    assert "pytest" in text
    assert "--cov-fail-under=80" in text
    assert "linux/amd64,linux/arm64" in text
    assert "type=cacheonly" in text
    assert "scripts/check-contracts.sh" in text
    assert "docker/setup-qemu-action@v3" in text
    assert "docker/setup-buildx-action@v3" in text


def test_dockerfile_is_multistage_unprivileged_with_healthcheck() -> None:
    text = (ROOT / "Dockerfile").read_text(encoding="utf-8")
    assert text.count("FROM python:3.12-slim") >= 2
    assert "--uid 10001" in text
    assert "USER daas" in text
    assert "HEALTHCHECK" in text
    assert "/healthz" in text
    safe = text.index("safe.directory")
    user = text.index("USER daas")
    assert safe < user


def test_spec_lock_pins_tag_and_commit() -> None:
    lines = (ROOT / "spec.lock").read_text(encoding="utf-8").splitlines()
    values = dict(line.split("=", 1) for line in lines if "=" in line and not line.startswith("#"))
    assert values["repo"] == "https://github.com/t1menar/daas-infra.git"
    assert values["tag"] == "spec-v1.0"
    assert values["commit"] == SPEC_COMMIT
    assert "sha" not in values


def test_tree_sitter_versions_are_pinned() -> None:
    lock = (ROOT / "requirements.lock").read_text(encoding="utf-8")
    direct = (ROOT / "requirements.in").read_text(encoding="utf-8")
    for pin in TREE_SITTER_PINS:
        assert pin in lock
        assert pin in direct


def test_project_map_fixture_has_required_fields() -> None:
    data = json.loads((ROOT / "testdata/project_map.json").read_text(encoding="utf-8"))
    assert isinstance(data["name"], str) and data["name"]
    assert isinstance(data["description_ru"], str) and data["description_ru"]
    assert isinstance(data["languages"], list)
    assert isinstance(data["stack"], list)
    assert isinstance(data["entrypoints"], list)
    assert isinstance(data["unparsed_files"], list)
    for item in data["stack"]:
        assert isinstance(item["name"], str)
        assert isinstance(item["version"], str)
    assert set(data) == {
        "name",
        "description_ru",
        "languages",
        "stack",
        "entrypoints",
        "unparsed_files",
    }


def test_prompt_files_are_present() -> None:
    prompts = ROOT / "src/daas_analyzer/prompts"
    names = sorted(path.name for path in prompts.glob("*.md"))
    assert names == [
        "api.md",
        "chunks.md",
        "diagnose.md",
        "documentation.md",
        "integrations.md",
        "minimal-edit.md",
        "modules.md",
        "project-map.md",
        "system.md",
        "triage.md",
    ]
