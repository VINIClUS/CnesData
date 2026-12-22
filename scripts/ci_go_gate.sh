#!/usr/bin/env bash
# Go gate of the required PR job. Usage: ci_go_gate.sh changed (reads BASE_SHA) | gate
set -euo pipefail
cd "$(dirname "$0")/.."

GOLANGCI_LINT_VERSION="2.14.0"

# Fails closed: only a fetched base with an empty diff skips the gate.
cmd_changed() {
  local base="${BASE_SHA:-}"
  if [ -n "$base" ] \
    && { git cat-file -e "${base}^{commit}" 2>/dev/null \
      || git fetch -q --no-tags --depth=1 origin "$base"; } \
    && git diff --quiet "$base" HEAD -- apps/dump_agent_go docs/contracts/openapi.json \
      apps/data_processor/tests/fixtures/sia/edge_golden tests/fixtures/delta_roundtrip \
      docs/fixtures/data-plane docs/runbooks/dumpagent-install-windows.md \
      .github/workflows/ci.yml scripts/ci_go_gate.sh; then
    echo "run=false"
  else
    echo "run=true"
  fi
}

require_lint_version() {
  local found
  found="$(golangci-lint version)"
  case "$found" in
    *"version v${GOLANGCI_LINT_VERSION} "* | *"version ${GOLANGCI_LINT_VERSION} "*) ;;
    *)
      printf 'golangci_lint_version_mismatch expected=%s\n' "$GOLANGCI_LINT_VERSION" >&2
      exit 1
      ;;
  esac
}

cmd_gate() {
  require_lint_version
  cd apps/dump_agent_go
  go mod tidy
  git diff --exit-code go.mod go.sum
  go generate ./...
  git diff --exit-code internal/apiclient/generated.go
  golangci-lint run --timeout=5m
  GOOS=windows golangci-lint run --timeout=5m --enable-only depguard
  golangci-lint fmt --diff
  go vet ./...
  GOOS=windows GOARCH=amd64 go build -trimpath -o /dev/null ./cmd/dumpagent
  go test -count=1 ./...
}

case "${1:-}" in
  changed | gate) "cmd_$1" ;;
  *)
    echo "usage: ci_go_gate.sh changed|gate" >&2
    exit 2
    ;;
esac
