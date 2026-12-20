#!/usr/bin/env bash
# Go mutation score (gremlins) per package of dump_agent_go cannot drop by more than 1 point.
# Covers extractor, writer and apiclient minus the oapi-codegen output. Their tests read the SIA
# DBF fixtures, which live in LFS and are pulled here when only the pointers are checked out
# (inline filter config, so a clone without `git lfs install` still gets the real files).
# GOTOOLCHAIN defaults to local, so a Go older than go.mod fails instead of downloading another.
# GREMLINS_BUILD_GOTOOLCHAIN only builds the gremlins binary: v0.7.0+ declares go 1.27.0, and
# CI pins Go 1.26.12 like Jenkins. The mutated tests still run on GOTOOLCHAIN. Drop it once
# Jenkins and the agent go.mod move to the 1.27 series.
# --retry-timed-out reruns each timed-out mutant alone, so a loaded runner does not flip it
# between RUN TIMED OUT (killed) and LIVED.
# QUALITY_SKIP_MUTATION=1 hands it to its own CI job.
set -euo pipefail
# shellcheck source=scripts/quality/lib.sh
source "$(dirname "$0")/../lib.sh"

if [ "${QUALITY_SKIP_MUTATION:-0}" = "1" ]; then
  printf 'quality_check_delegated name=31-gremlins reason=QUALITY_SKIP_MUTATION\n'
  exit 0
fi

gremlins_module="github.com/go-gremlins/gremlins/cmd/gremlins@v0.9.2"
module_dir="apps/dump_agent_go"
fixtures="$module_dir/test/integration/fixtures/sia_synthetic"
packages=(./internal/extractor ./internal/writer ./internal/apiclient)
export GOTOOLCHAIN="${GOTOOLCHAIN:-local}"
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT

for fixture in "$fixtures"/*.DBF; do
  if head -c 40 "$fixture" | grep -aq '^version https://git-lfs'; then
    git -c filter.lfs.process='git-lfs filter-process' -c filter.lfs.required=true \
      -c filter.lfs.smudge='git-lfs smudge -- %f' -c filter.lfs.clean='git-lfs clean -- %f' \
      lfs pull --include="$fixtures/*"
    break
  fi
done

GOTOOLCHAIN="${GREMLINS_BUILD_GOTOOLCHAIN:-$GOTOOLCHAIN}" GOBIN="$work/bin" \
  go install "$gremlins_module"
started="$(date +%s)"
if ! (cd "$module_dir" && "$work/bin/gremlins" unleash --output "$work/report.json" \
  --exclude-files 'generated\.go$' --workers "${GREMLINS_WORKERS:-$(nproc)}" --retry-timed-out \
  "${packages[@]}") >"$work/gremlins.log" 2>&1; then
  tail -n 60 "$work/gremlins.log"
  printf 'gremlins_failed log_tail_above=1\n'
  exit 2
fi
grep -E '^(Killed|Timed out|Test efficacy|Mutator coverage)' "$work/gremlins.log" || true
printf 'gremlins_done elapsed=%s\n' "$(($(date +%s) - started))"
uv run --no-build python -m scripts.quality.adapters.gremlins --module-dir "$module_dir" \
  <"$work/report.json" >"$work/current.txt"
sed 's/^/gremlins_score /' "$work/current.txt"
ratchet_run scores gremlins "$work/current.txt" --tolerance 1.0
