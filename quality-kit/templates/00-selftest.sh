#!/usr/bin/env bash
# Proves the ratchet in a throwaway repo: baseline passes, regression fails, shrinkable fails.
set -euo pipefail
unset GITHUB_BASE_REF GITHUB_STEP_SUMMARY RATCHET_MODE RATCHET_ACCEPT_REGRESSION

quality="$(cd "$(dirname "$0")/.." && pwd)"
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT
mkdir -p "$work/scripts/quality/checks.d"
cp "$quality/ratchet.py" "$quality/lib.sh" "$work/scripts/quality/"
cp "$quality/checks.d/10-fixme.sh" "$work/scripts/quality/checks.d/"
cd "$work"
git init -q

expect() {
  local want="$1" message="$2" out rc=0
  out="$(bash scripts/quality/checks.d/10-fixme.sh 2>&1)" || rc=$?
  if [[ "$rc" -ne "$want" || "$out" != *"$message"* ]]; then
    printf 'quality_selftest_failed expected=%s rc=%s\n%s\n' "$message" "$rc" "$out"
    exit 1
  fi
}

printf 'FIXME\n' >legacy.txt
RATCHET_MODE=init bash scripts/quality/checks.d/10-fixme.sh
expect 0 ratchet_ok
printf 'FIXME\n' >seeded.txt
expect 1 ratchet_regression
rm seeded.txt legacy.txt
expect 1 ratchet_stale
