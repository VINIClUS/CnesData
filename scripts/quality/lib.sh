# shellcheck shell=bash
# Shared helpers for quality checks; source this file, do not execute it.

# Writes the base branch baseline of <tool> and the base accepted-regressions file.
# On pull requests (GITHUB_BASE_REF set) the base is the first parent of the merge ref that
# actions/checkout fetched, so re-runs and a moving base branch do not change the comparison.
# Outside pull requests both outputs stay empty. Returns 2 when the base cannot be resolved.
_ratchet_base_files() {
  local tool="$1" out_baseline="$2" out_accepted="$3" parents base
  : >"$out_baseline"
  : >"$out_accepted"
  [ -n "${GITHUB_BASE_REF:-}" ] || return 0
  parents="$(git cat-file -p HEAD | sed -n 's/^parent //p')"
  if [ "$(printf '%s\n' "$parents" | grep -c .)" -ne 2 ]; then
    printf 'ratchet_base_not_merge_ref tool=%s head=%s\n' "$tool" "$(git rev-parse HEAD)" >&2
    return 2
  fi
  base="$(printf '%s\n' "$parents" | head -n 1)"
  if ! git cat-file -e "${base}^{commit}" 2>/dev/null &&
    ! git fetch --quiet --no-tags --depth=1 origin "$base" 2>/dev/null; then
    printf 'ratchet_base_fetch_failed tool=%s base=%s\n' "$tool" "$base" >&2
    return 2
  fi
  git show "${base}:quality/baselines/${tool}.json" >"$out_baseline" 2>/dev/null ||
    : >"$out_baseline"
  git show "${base}:quality/accepted-regressions.txt" >"$out_accepted" 2>/dev/null ||
    : >"$out_accepted"
}

# ratchet_run <violations|scores> <tool> <current-state-file> [extra ratchet args]
# Mode from RATCHET_MODE=check|update|init; RATCHET_ACCEPT_REGRESSION=1 lets update grow.
# On pull requests, check also compares against the base baseline; growth there needs a line
# added by the PR to quality/accepted-regressions.txt.
ratchet_run() {
  local kind="$1" tool="$2" current="$3"
  shift 3
  local -a extra=("$@")
  local mode="${RATCHET_MODE:-check}" base base_accepted rc=0
  if [ "${RATCHET_ACCEPT_REGRESSION:-0}" = "1" ]; then
    extra+=(--accept-regression)
  fi
  base="$(mktemp)"
  base_accepted="$(mktemp)"
  if [ "$mode" = "check" ]; then
    if ! _ratchet_base_files "$tool" "$base" "$base_accepted"; then
      rm -f "$base" "$base_accepted"
      return 2
    fi
    if [ -s "$base" ]; then
      extra+=(--base-baseline "$base" --accepted quality/accepted-regressions.txt
        --base-accepted "$base_accepted")
    fi
  fi
  uv run --no-build python scripts/quality/ratchet.py "$mode" \
    --kind "$kind" --tool "$tool" --current "$current" \
    --update-command "RATCHET_MODE=update bash $0" "${extra[@]}" || rc=$?
  rm -f "$base" "$base_accepted"
  return "$rc"
}
