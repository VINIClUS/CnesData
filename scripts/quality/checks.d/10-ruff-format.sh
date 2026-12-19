#!/usr/bin/env bash
# Formatting: new or already formatted files cannot regress; legacy shrinks via the baseline.
set -euo pipefail
# shellcheck source=scripts/quality/lib.sh
source "$(dirname "$0")/../lib.sh"

raw="$(mktemp)"
current="$(mktemp)"
trap 'rm -f "$raw" "$current"' EXIT

rc=0
uv run --no-build ruff format --check . >"$raw" 2>&1 || rc=$?
if [ "$rc" -gt 1 ]; then
  cat "$raw"
  exit "$rc"
fi
uv run --no-build python scripts/quality/adapters/ruff_format.py <"$raw" >"$current"
ratchet_run violations ruff-format "$current"
