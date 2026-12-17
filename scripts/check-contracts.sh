#!/usr/bin/env bash
# Сверяет промпты, схемы шагов и их testdata со spec.lock.
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$root"

lock="$root/spec.lock"
if [[ ! -f "$lock" ]]; then
  echo "spec.lock не найден" >&2
  exit 1
fi

read_value() {
  local key="$1"
  local line
  line="$(grep -E "^${key}=" "$lock" | head -n 1 || true)"
  if [[ -z "$line" ]]; then
    printf ''
    return
  fi
  printf '%s' "${line#*=}"
}

repo="$(read_value repo)"
tag="$(read_value tag)"
sha="$(read_value sha)"
commit="$(read_value commit)"

if [[ -z "$repo" ]]; then
  echo "spec.lock: нет repo=" >&2
  exit 1
fi
if [[ -n "$tag" && -n "$sha" ]]; then
  echo "spec.lock: одновременно tag= и sha= нельзя" >&2
  exit 1
fi
if [[ -z "$tag" && -z "$sha" ]]; then
  echo "spec.lock: нет tag= и нет sha=" >&2
  exit 1
fi

if [[ -n "${PYTHON:-}" ]]; then
  py="$PYTHON"
elif [[ -x "$root/.venv/bin/python" ]]; then
  py="$root/.venv/bin/python"
else
  py="python3"
fi

spec_dir="${SPEC_DIR:-$root/spec}"
cleanup=""
if [[ ! -f "$spec_dir/docs/contracts/llm/project_map.schema.json" ]]; then
  spec_dir="$(mktemp -d)"
  cleanup="$spec_dir"
  trap 'rm -rf "$cleanup"' EXIT
  export GIT_TERMINAL_PROMPT=0
  if [[ -n "$tag" ]]; then
    git clone --depth 1 --branch "$tag" "$repo" "$spec_dir"
  else
    git init "$spec_dir"
    git -C "$spec_dir" remote add origin "$repo"
    git -C "$spec_dir" fetch --depth 1 origin "$sha"
    git -C "$spec_dir" checkout --detach FETCH_HEAD
  fi
fi

head_sha="$(git -C "$spec_dir" rev-parse HEAD)"
if [[ -n "$commit" && "$head_sha" != "$commit" ]]; then
  echo "spec.lock commit=$commit, HEAD спеки $head_sha" >&2
  exit 1
fi
if [[ -n "$sha" && "$head_sha" != "$sha" ]]; then
  echo "spec.lock sha=$sha, HEAD спеки $head_sha" >&2
  exit 1
fi

diff -ru "$root/src/daas_analyzer/prompts" "$spec_dir/docs/analyzer/prompts"

schema_pairs=(
  "project_map|src/daas_analyzer/pipelines/steps/project_map.schema.json|docs/contracts/llm/project_map.schema.json|testdata/project_map.json"
  "modules|src/daas_analyzer/pipelines/steps/modules.schema.json|docs/contracts/llm/modules.schema.json|testdata/modules.json"
  "api|src/daas_analyzer/pipelines/steps/api.schema.json|docs/contracts/llm/api.schema.json|testdata/api.json"
  "integrations|src/daas_analyzer/pipelines/steps/integrations.schema.json|docs/contracts/llm/integrations.schema.json|testdata/integrations.json"
  "documentation|src/daas_analyzer/pipelines/steps/documentation.schema.json|docs/contracts/llm/documentation.schema.json|testdata/documentation.json"
  "chunks|src/daas_analyzer/pipelines/steps/chunks.schema.json|docs/contracts/llm/chunks.schema.json|testdata/chunks.json"
  "triage|src/daas_analyzer/pipelines/steps/triage.schema.json|docs/contracts/llm/triage.schema.json|testdata/triage.json"
)
py_args=()
for pair in "${schema_pairs[@]}"; do
  IFS='|' read -r name copy_rel spec_rel example_rel <<<"$pair"
  if ! cmp -s "$root/$copy_rel" "$spec_dir/$spec_rel"; then
    echo "$name.schema.json не совпадает со спекой" >&2
    exit 1
  fi
  py_args+=("$spec_dir/$spec_rel" "$root/$example_rel")
done
py_args+=("$spec_dir/docs/contracts/llm/integrations.schema.json" "$root/testdata/inventory_integrations.json")

"$py" - "${py_args[@]}" <<'PY'
import json
import sys
from pathlib import Path

try:
    from jsonschema import Draft202012Validator
    from jsonschema.exceptions import ValidationError
except ImportError:
    print("Нужен пакет jsonschema", file=sys.stderr)
    sys.exit(1)

args = sys.argv[1:]
if len(args) % 2 != 0:
    print("Ожидались пары схема и пример", file=sys.stderr)
    sys.exit(1)
for schema_path, example_path in zip(args[0::2], args[1::2], strict=True):
    with open(schema_path, encoding="utf-8") as schema_file:
        schema = json.load(schema_file)
    with open(example_path, encoding="utf-8") as example_file:
        example = json.load(example_file)
    example_name = Path(example_path).name
    schema_name = Path(schema_path).name
    try:
        Draft202012Validator(schema).validate(example)
    except ValidationError as exc:
        print(f"testdata/{example_name} не проходит схему: {exc.message}", file=sys.stderr)
        sys.exit(1)
    print(f"testdata/{example_name} проходит {schema_name}")
PY
