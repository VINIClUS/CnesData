# shellcheck shell=bash
# Shared helpers for quality checks; source this file, do not execute it.

# Writes the base branch baseline for <tool> to <out>; empty output when unavailable.
# Only active on pull requests (GITHUB_BASE_REF set), so a PR cannot grow its own baseline.
_ratchet_base_baseline() {
  local tool="$1" out="$2"
  : >"$out"
  [ -n "${GITHUB_BASE_REF:-}" ] || return 0
  if ! git fetch --quiet --no-tags --depth=1 origin "$GITHUB_BASE_REF" 2>/dev/null; then
    printf 'ratchet_base_fetch_failed tool=%s base=%s\n' "$tool" "$GITHUB_BASE_REF" >&2
    return 1
  fi
  git show "FETCH_HEAD:quality/baselines/${tool}.json" >"$out" 2>/dev/null || : >"$out"
}

# ratchet_run <violations|scores> <tool> <current-state-file> [extra ratchet args]
# Mode from RATCHET_MODE=check|update|init; RATCHET_ACCEPT_REGRESSION=1 lets update grow.
# On pull requests, check also compares against the base branch baseline; growth there needs
# an entry in quality/accepted-regressions.txt.
ratchet_run() {
  local kind="$1" tool="$2" current="$3"
  shift 3
  local -a extra=("$@")
  local mode="${RATCHET_MODE:-check}" base rc=0
  if [ "${RATCHET_ACCEPT_REGRESSION:-0}" = "1" ]; then
    extra+=(--accept-regression)
  fi
  base="$(mktemp)"
  if [ "$mode" = "check" ]; then
    _ratchet_base_baseline "$tool" "$base" || { rm -f "$base"; return 2; }
    if [ -s "$base" ]; then
      extra+=(--base-baseline "$base" --accepted quality/accepted-regressions.txt)
    fi
  fi
  uv run --no-build python scripts/quality/ratchet.py "$mode" \
    --kind "$kind" --tool "$tool" --current "$current" \
    --update-command "RATCHET_MODE=update bash $0" "${extra[@]}" || rc=$?
  rm -f "$base"
  return "$rc"
}
