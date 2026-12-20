#!/usr/bin/env bash
# Guarantees no Python component in packages/*/src or apps/*/src drifts away from the main
# sequence: score 100*(1-D) per component, D = |A + I - 1|, may drop at most the tolerance.
# Only components where one change (a module import or a unit) cannot move D past the tolerance
# are gated: Ca+Ce and abstract+concrete units >= ceil(100/tolerance)-1. Update only raises a
# score; on a PR, a drop past the tolerance needs a decimal floor in accepted-regressions.txt.
# Definitions in docs/quality.md; the full ranking is in nightly.d/60.
set -euo pipefail
# shellcheck source=scripts/quality/lib.sh
source "$(dirname "$0")/../lib.sh"

tolerance=5.0
current="$(mktemp)"
trap 'rm -f "$current"' EXIT

git -c core.quotePath=false ls-files -z --cached --others --exclude-standard -- \
  ':(glob)packages/*/src/**/*.py' ':(glob)apps/*/src/**/*.py' |
  uv run --no-build python -m scripts.quality.fitness main-sequence --tolerance "$tolerance" \
    >"$current"
ratchet_run scores fitness-main-sequence "$current" --tolerance "$tolerance"
