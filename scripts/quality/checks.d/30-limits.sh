#!/usr/bin/env bash
# Guarantees the CLAUDE.md hard limits on every *.py listed by git; legacy only shrinks.
# Body <= 50 lines (docstring included), file <= 500, parameters <= 4, nesting <= 3; a key
# repeats once per unit above its limit. self/cls, *args/**kwargs, @overload and methods with
# typing's @override are not counted as parameters; elif does not add nesting.
set -euo pipefail
# shellcheck source=scripts/quality/lib.sh
source "$(dirname "$0")/../lib.sh"

current="$(mktemp)"
trap 'rm -f "$current"' EXIT

git -c core.quotePath=false ls-files -z --cached --others --exclude-standard -- '*.py' |
  uv run --no-build python scripts/quality/check_limits.py >"$current"
ratchet_run violations limits "$current"
