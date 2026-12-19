#!/usr/bin/env bash
# Regras ast-grep (relógio direto, f-string e PII em logger, chave TENANT# fora do helper):
# legado só encolhe. Regras e casos em quality/ast-grep/; escopo packages/, apps/, scripts/, tests/.
set -euo pipefail
# shellcheck source=scripts/quality/lib.sh
source "$(dirname "$0")/../lib.sh"

raw="$(mktemp)"
current="$(mktemp)"
trap 'rm -f "$raw" "$current"' EXIT

uv run --no-build ast-grep scan --json=stream packages apps scripts tests >"$raw"
uv run --no-build python -m scripts.quality.adapters.ast_grep <"$raw" >"$current"
ratchet_run violations ast-grep "$current"
