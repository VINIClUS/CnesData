#!/usr/bin/env bash
# Guarantees no new unused Python code in packages/*/src and apps/*/src (vulture); legacy shrinks.
# deploy/ and scripts/ (tests excluded) count as usage but get no keys; code reached only from
# tests counts as unused. quality/vulture_whitelist.py lists what vulture cannot see: FastAPI
# routes, pydantic hooks, Protocol members, fields of dataclass/enum/pandera/pydantic classes.
set -euo pipefail
# shellcheck source=scripts/quality/lib.sh
source "$(dirname "$0")/../lib.sh"

current="$(mktemp)"
trap 'rm -f "$current"' EXIT

{
  git -c core.quotePath=false ls-files -z --cached --others --exclude-standard -- \
    'packages/*/src/*.py' 'apps/*/src/*.py'
  git -c core.quotePath=false ls-files -z --cached --others --exclude-standard -- \
    'deploy/*.py' 'scripts/*.py' ':(exclude)*/tests/*' ':(exclude)*_test.py' \
    ':(exclude)*/test_*.py' ':(exclude)*/conftest.py'
} | uv run --no-build python -m scripts.quality.adapters.vulture quality/vulture_whitelist.py \
  >"$current"
ratchet_run violations dead-code-py "$current"
