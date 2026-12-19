#!/usr/bin/env bash
# Hard limits do CLAUDE.md (corpo <=50, arquivo <=500, parâmetros <=4, aninhamento <=3):
# legado só encolhe. Corpo = linhas físicas do 1o statement (docstring inclusa) ao fim.
# Parâmetros seguem o PLR0913 do ruff (max-args=4): self/cls de método, *args/**kwargs e nomes
# `_x` não contam; @override/@overload são isentos. Aninhamento conta if/for/while/with/try/match
# (elif não aninha; def/class reiniciam). Escopo: Python versionado ou novo não ignorado em
# packages/, apps/, scripts/ e tests/.
set -euo pipefail
# shellcheck source=scripts/quality/lib.sh
source "$(dirname "$0")/../lib.sh"

current="$(mktemp)"
trap 'rm -f "$current"' EXIT

git ls-files --cached --others --exclude-standard -- \
  'packages/*.py' 'apps/*.py' 'scripts/*.py' 'tests/*.py' |
  uv run --no-build python scripts/quality/check_limits.py >"$current"
ratchet_run violations limits "$current"
