#!/usr/bin/env bash
# Regras ast-grep (relógio direto, f-string e PII em logger, chave TENANT# fora do helper):
# legado só encolhe. Cada comentário `ast-grep-ignore` vira a chave path::ast-grep-ignore::símbolo,
# então suprimir também regride. Regras e casos em quality/ast-grep/; escopo: todo *.py do repo.
set -euo pipefail
# shellcheck source=scripts/quality/lib.sh
source "$(dirname "$0")/../lib.sh"

raw="$(mktemp)"
current="$(mktemp)"
trap 'rm -f "$raw" "$current"' EXIT

uv run --no-build ast-grep scan --json=stream . >"$raw"
uv run --no-build python -m scripts.quality.adapters.ast_grep <"$raw" >"$current"
git -c core.quotePath=false ls-files -z --cached --others --exclude-standard -- '*.py' |
  uv run --no-build python -m scripts.quality.adapters.ast_grep --suppressions >>"$current"
ratchet_run violations ast-grep "$current"
