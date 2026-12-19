#!/usr/bin/env bash
# Guarantees no new unused Python code in packages/*/src and apps/*/src (vulture); legacy shrinks.
# Code reached only from tests counts as unused. quality/vulture_whitelist.py lists what vulture
# cannot see: FastAPI route and pydantic validator decorators, pydantic model fields, Protocol
# members, runtime hooks and names called from outside src (entrypoints, deploy/, scripts/).
set -euo pipefail
# shellcheck source=scripts/quality/lib.sh
source "$(dirname "$0")/../lib.sh"

current="$(mktemp)"
trap 'rm -f "$current"' EXIT

git -c core.quotePath=false ls-files -z --cached --others --exclude-standard -- \
  'packages/*/src/*.py' 'apps/*/src/*.py' |
  uv run --no-build python -m scripts.quality.adapters.vulture quality/vulture_whitelist.py \
    >"$current"
ratchet_run violations dead-code-py "$current"
