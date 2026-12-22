#!/usr/bin/env bash
# Guarantees no new Go function unreachable from the apps/dump_agent_go mains (deadcode pinned by
# the tool directive in tools.go.mod, kept out of the agent's go.mod and of the Trivy scan; built
# for the host because go tool with GOOS=windows cannot exec it); legacy shrinks. A function counts
# as dead only if every GOOS build that compiles its file reports it; test-only callers do not
# count. Generated files are skipped. A missing Go toolchain fails the check instead of skipping it.
set -euo pipefail
# shellcheck source=scripts/quality/lib.sh
source "$(dirname "$0")/../lib.sh"

module=apps/dump_agent_go
if ! command -v go >/dev/null 2>&1; then
  printf 'dead_code_toolchain_missing tool=deadcode fix="instale Go 1.26 (setup-go)"\n' >&2
  exit 2
fi

scratch="$(mktemp -d)"
current="$(mktemp)"
trap 'rm -rf "$scratch" "$current"' EXIT

(cd "$module" && env -u GOOS -u GOARCH go build -modfile=tools.go.mod -o "$scratch/deadcode" \
  golang.org/x/tools/cmd/deadcode)
files_template='{{$dir := .Dir}}{{range .GoFiles}}{{$dir}}/{{.}}{{"\n"}}{{end}}'
runs=()
for goos in linux windows; do
  (
    export GOOS="$goos" GOARCH=amd64 CGO_ENABLED=0
    cd "$module"
    go list -f "$files_template" ./... >"$scratch/$goos.files"
    "$scratch/deadcode" -json ./... >"$scratch/$goos.json"
  )
  runs+=("$scratch/$goos.json" "$scratch/$goos.files")
done
uv run --no-build python -m scripts.quality.adapters.go_deadcode "$module" "${runs[@]}" \
  >"$current"
ratchet_run violations dead-code-go "$current"
