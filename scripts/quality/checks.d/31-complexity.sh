#!/usr/bin/env bash
# Guarantees cyclomatic complexity <= 10 (ruff C901) and no print (T20); legacy only shrinks.
# ruff --isolated runs over every *.py listed by git, so noqa, per-file-ignores, a nested
# ruff.toml, exclude or .ignore cannot hide a violation. C901 keys repeat per point above 10.
set -euo pipefail
# shellcheck source=scripts/quality/lib.sh
source "$(dirname "$0")/../lib.sh"

raw="$(mktemp)"
errors="$(mktemp)"
current="$(mktemp)"
trap 'rm -f "$raw" "$errors" "$current"' EXIT

if ! git -c core.quotePath=false ls-files -z --cached --others --exclude-standard -- '*.py' |
  xargs -0 -r uv run --no-build ruff check --isolated --select C901,T20 \
    --config 'lint.mccabe.max-complexity = 10' --config 'target-version = "py313"' \
    --ignore-noqa --exit-zero --no-fix --output-format json-lines >"$raw" 2>"$errors"; then
  cat "$errors"
  exit 2
fi
uv run --no-build python -m scripts.quality.adapters.ruff_json <"$raw" >"$current"
ratchet_run violations complexity "$current"
