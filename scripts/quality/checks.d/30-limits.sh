#!/usr/bin/env bash
# Guarantees function body <= 50 lines (docstring included) and file <= 500 on every *.py listed
# by git; a key repeats once per line above its limit and legacy only shrinks. The other hard
# limits are ruff rules.
set -euo pipefail
# shellcheck source=scripts/quality/lib.sh
source "$(dirname "$0")/../lib.sh"

current="$(mktemp)"
trap 'rm -f "$current"' EXIT

git -c core.quotePath=false ls-files -z --cached --others --exclude-standard -- '*.py' |
  uv run --no-build python -m scripts.quality.check_limits >"$current"
ratchet_run violations limits "$current"
