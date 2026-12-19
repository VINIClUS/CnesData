#!/usr/bin/env bash
# Hard limits do CLAUDE.md (corpo <=50, arquivo <=500, parâmetros <=4, aninhamento <=3):
# legado só encolhe. Corpo = linhas físicas do 1o statement (docstring inclusa) ao fim.
# Parâmetros: self/cls de método não contam; *args/**kwargs não contam (não são posicionais
# nomeados); @override/@overload são isentos (assinatura imposta pela base ou pelo stub).
# Aninhamento conta if/for/while/with/try/match (elif não aninha; def/class reiniciam).
# Escopo: todo *.py versionado ou novo não ignorado do repo, lido com -z (nomes não-ASCII).
set -euo pipefail
# shellcheck source=scripts/quality/lib.sh
source "$(dirname "$0")/../lib.sh"

current="$(mktemp)"
trap 'rm -f "$current"' EXIT

git -c core.quotePath=false ls-files -z --cached --others --exclude-standard -- '*.py' |
  uv run --no-build python scripts/quality/check_limits.py >"$current"
ratchet_run violations limits "$current"
