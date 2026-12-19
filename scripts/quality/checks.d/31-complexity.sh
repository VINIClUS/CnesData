#!/usr/bin/env bash
# Complexidade ciclomática <=10 (ruff C901) e nenhum print/pprint (ruff T20): legado só encolhe.
# Regras selecionadas aqui, sem mexer em [tool.ruff]; --ignore-noqa impede que `# noqa` ou
# `# ruff: noqa` escondam violações do ratchet. Escopo: todo *.py do repo que o ruff enxerga.
set -euo pipefail
# shellcheck source=scripts/quality/lib.sh
source "$(dirname "$0")/../lib.sh"

raw="$(mktemp)"
errors="$(mktemp)"
current="$(mktemp)"
trap 'rm -f "$raw" "$errors" "$current"' EXIT

rc=0
uv run --no-build ruff check --select C901,T20 --config 'lint.mccabe.max-complexity = 10' \
  --ignore-noqa --output-format json --no-fix . >"$raw" 2>"$errors" || rc=$?
if [ "$rc" -gt 1 ]; then
  cat "$errors" "$raw"
  exit "$rc"
fi
uv run --no-build python -m scripts.quality.adapters.ruff_json <"$raw" >"$current"
ratchet_run violations complexity "$current"
