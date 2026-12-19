# shellcheck shell=bash
# Funções compartilhadas pelos checks de qualidade; usar com `source`, não executar.

# ratchet_run <violations|scores> <tool> <arquivo-com-estado-atual> [args extras do ratchet]
# Modo por RATCHET_MODE=check|update|init; RATCHET_ACCEPT_REGRESSION=1 aceita crescimento.
ratchet_run() {
  local kind="$1" tool="$2" current="$3"
  shift 3
  local -a extra=("$@")
  if [ "${RATCHET_ACCEPT_REGRESSION:-0}" = "1" ]; then
    extra+=(--accept-regression)
  fi
  uv run --no-build python scripts/quality/ratchet.py "${RATCHET_MODE:-check}" \
    --kind "$kind" --tool "$tool" --current "$current" \
    --update-command "RATCHET_MODE=update bash $0" "${extra[@]}"
}
