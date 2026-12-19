#!/usr/bin/env bash
# Prints the full architecture fitness report: Python and Go components by D, cycles (runtime
# and TYPE_CHECKING), depth, mixins, churn x complexity hotspots and the D-1/D-2/D-3 targets.
# Report only, no ratchet. Go is measured with GOOS=linux and windows by a stdlib-only extractor
# whose own go test runs first and fails the check (rc=1); a missing Go toolchain or git history
# fails it with rc=2 instead of skipping.
# FITNESS_REPORT_OUT=<file> also writes the report there; FITNESS_CHURN_SINCE sets the window.
set -euo pipefail

module=apps/dump_agent_go
since="${FITNESS_CHURN_SINCE:-180 days ago}"
if ! command -v go >/dev/null 2>&1; then
  printf 'fitness_toolchain_missing tool=go fix="instale Go 1.26 (setup-go)"\n' >&2
  exit 2
fi
if [ "$(git rev-parse --is-shallow-repository)" = true ]; then
  mapfile -t boundary <"$(git rev-parse --git-path shallow)"
  if ! git fetch --quiet --no-tags --shallow-since="$since" origin "${boundary[@]}"; then
    printf 'fitness_history_unavailable since="%s" fix="git fetch --unshallow"\n' "$since" >&2
    exit 2
  fi
fi

extractor=scripts/quality/fitness/go
if ! (cd "$extractor" && env -u GOOS -u GOARCH go test ./...); then
  printf 'fitness_go_test_failed dir=%s fix="go test ./..."\n' "$extractor" >&2
  exit 1
fi

scratch="$(mktemp -d)"
trap 'rm -rf "$scratch"' EXIT

(cd "$extractor" && env -u GOOS -u GOARCH go build -o "$scratch/fitness-go" .)
go_args=()
for goos in linux windows; do
  (cd "$module" && GOOS="$goos" GOARCH=amd64 CGO_ENABLED=0 go list -json ./...) \
    >"$scratch/$goos.list.json"
  "$scratch/fitness-go" <"$scratch/$goos.list.json" >"$scratch/$goos.facts.json"
  go_args+=(--go "$scratch/$goos.list.json" "$scratch/$goos.facts.json")
done
git log --since="$since" --format= --name-only --no-renames >"$scratch/churn.txt"

git -c core.quotePath=false ls-files -z --cached --others --exclude-standard -- \
  'packages/*/src/*.py' 'apps/*/src/*.py' |
  uv run --no-build python -m scripts.quality.fitness report --churn "$scratch/churn.txt" \
    "${go_args[@]}" >"$scratch/report.md"
cat "$scratch/report.md"
if [ -n "${FITNESS_REPORT_OUT:-}" ]; then
  cp "$scratch/report.md" "$FITNESS_REPORT_OUT"
fi
if [ -n "${GITHUB_STEP_SUMMARY:-}" ]; then
  cat "$scratch/report.md" >>"$GITHUB_STEP_SUMMARY"
fi
