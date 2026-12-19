#!/usr/bin/env bash
# Guarantees the ast-grep rules in quality/ast-grep/ on every *.py listed by git; legacy shrinks.
# Each match hidden by an inline ast-grep-ignore becomes path::ast-grep-ignore::<symbol>, so
# suppressing also regresses; the whole-file form (comment on line 1, then a blank line) fails.
set -euo pipefail
# shellcheck source=scripts/quality/lib.sh
source "$(dirname "$0")/../lib.sh"

files="$(mktemp)"
raw="$(mktemp)"
current="$(mktemp)"
trap 'rm -f "$files" "$raw" "$current"' EXIT

git -c core.quotePath=false ls-files -z --cached --others --exclude-standard -- '*.py' >"$files"
xargs -0 -r uv run --no-build ast-grep scan --json=stream <"$files" >"$raw"
uv run --no-build python -m scripts.quality.adapters.ast_grep <"$raw" >"$current"
uv run --no-build python -m scripts.quality.adapters.ast_grep --suppressions <"$files" >>"$current"
ratchet_run violations ast-grep "$current"
