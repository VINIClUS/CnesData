#!/usr/bin/env bash
# Steps of the dumpagent job (Jenkinsfile.dumpagent). This script always comes from main;
# the binary is built from the tag in a separate worktree.
set -euo pipefail

OUT="${OUT:-out}"
SRC="${OUT}/src"
REPOSITORY="VINIClUS/CnesData"
# Same series as the PR CI (dump-agent-go.yml); sha256 from go.dev/dl and the release checksums.
GO_VERSION="1.26.12"
GO_SHA256="625e6b3f7170876645a980a9c5813c1bba8b3182ba2d06f002b8dcbb599b9f1f"
GOLANGCI_LINT_VERSION="2.14.0"
GOLANGCI_LINT_SHA256="ab90aeb7b066f92a33415b638a50fe5344bbb75a0d32ad30cc248d88f81032ab"
LINT_RELEASES="https://github.com/golangci/golangci-lint/releases/download"

fail() {
  printf '%s\n' "$*" >&2
  exit 1
}

fetch_pinned() {
  local url="$1" sha="$2" file="$3"
  if [ ! -f "$file" ]; then
    curl -fsSL --retry 3 -o "${file}.part" "$url"
    mv "${file}.part" "$file"
  fi
  printf '%s  %s\n' "$sha" "$file" | sha256sum --check --status - \
    || { rm -f "$file"; fail "sha256_mismatch file=${file##*/}"; }
}

use_toolchain() {
  local dir go_tgz lint_tgz
  [ "$(uname -m)" = x86_64 ] || fail "toolchain_arch_unsupported arch=$(uname -m)"
  mkdir -p "${OUT}/toolchain"
  dir="$(cd "${OUT}/toolchain" && pwd)"
  go_tgz="${dir}/go${GO_VERSION}.linux-amd64.tar.gz"
  lint_tgz="${dir}/golangci-lint-${GOLANGCI_LINT_VERSION}-linux-amd64.tar.gz"
  fetch_pinned "https://go.dev/dl/${go_tgz##*/}" "$GO_SHA256" "$go_tgz"
  fetch_pinned "${LINT_RELEASES}/v${GOLANGCI_LINT_VERSION}/${lint_tgz##*/}" \
    "$GOLANGCI_LINT_SHA256" "$lint_tgz"
  rm -rf "${dir}/go" "${dir}/golangci-lint"
  mkdir -p "${dir}/go" "${dir}/golangci-lint"
  tar -xzf "$go_tgz" -C "${dir}/go" --strip-components=1
  tar -xzf "$lint_tgz" -C "${dir}/golangci-lint" --strip-components=1
  export PATH="${dir}/go/bin:${dir}/golangci-lint:${PATH}" GOTOOLCHAIN=local
  go version
  golangci-lint version
}

require_env() {
  local name
  for name in "$@"; do
    [ -n "${!name:-}" ] || fail "env_missing name=${name}"
  done
}

py() {
  if [ -n "${DEPLOY_PYTHON:-}" ]; then
    "$DEPLOY_PYTHON" "$@"
  else
    uv run --no-project --python 3.13 python "$@"
  fi
}

dry_args() {
  if [ "${DRY_RUN:-true}" = false ]; then
    return 0
  fi
  require_env BUILD_NUMBER
  printf -- '--dry-run-build\n%s\n' "$BUILD_NUMBER"
}

version() { py -m deploy.dumpagent.release resolve --tag "$TAG" --field "${1:-version}"; }

r2_env() {
  require_env R2_ACCESS_KEY_ID R2_SECRET_ACCESS_KEY CNESDATA_RELEASES_ENDPOINT \
    CNESDATA_RELEASES_BUCKET
  export AWS_ACCESS_KEY_ID="$R2_ACCESS_KEY_ID" AWS_SECRET_ACCESS_KEY="$R2_SECRET_ACCESS_KEY"
  export AWS_ENDPOINT_URL="$CNESDATA_RELEASES_ENDPOINT" AWS_REGION=auto
  export AWS_CONFIG_FILE=/dev/null AWS_SHARED_CREDENTIALS_FILE=/dev/null
  export AWS_REQUEST_CHECKSUM_CALCULATION=when_required
  export AWS_RESPONSE_CHECKSUM_VALIDATION=when_required
}

cmd_resolve() {
  local tag_version tag_channel
  require_env TAG
  tag_version="$(version)"
  tag_channel="$(version channel)"
  printf 'dumpagent=resolve tag=%s version=%s channel=%s dry_run=%s\n' \
    "$TAG" "$tag_version" "$tag_channel" "${DRY_RUN:-true}"
  git fetch --no-tags origin "+refs/heads/main:refs/remotes/origin/main" \
    "+refs/tags/${TAG}:refs/tags/${TAG}"
  git merge-base --is-ancestor "refs/tags/${TAG}^{commit}" refs/remotes/origin/main \
    || fail "tag_not_on_main tag=${TAG}"
  git worktree remove --force "$SRC" 2>/dev/null || true
  rm -rf "$OUT"
  mkdir -p "$OUT"
  git worktree prune
  git worktree add --detach "$SRC" "refs/tags/${TAG}^{commit}"
  git -C "$SRC" lfs pull
}

cmd_preflight() {
  local -a dry
  r2_env
  mapfile -t dry < <(dry_args)
  py -m deploy.dumpagent.r2 preflight --bucket "$CNESDATA_RELEASES_BUCKET" --tag "$TAG" \
    "${dry[@]}"
}

require_c_compiler() {
  local cc="${CC:-gcc}"
  command -v "$cc" >/dev/null || fail "dumpagent_gate=missing_c_compiler cc=${cc}"
}

# Tags cut before the import boundaries have no depguard rules or formatter in their tree.
lint_boundaries() {
  if ! grep -qs 'dominio-sem-http' .golangci.yml; then
    printf 'gate_go_lint_skipped reason=tree_without_rules\n'
    return 0
  fi
  GOOS=windows golangci-lint run --timeout=10m --enable-only depguard
  golangci-lint fmt --diff
}

cmd_gate() {
  local total
  require_c_compiler
  use_toolchain
  cd "${SRC}/apps/dump_agent_go"
  export GOMAXPROCS="${GOMAXPROCS:-1}" GOMEMLIMIT="${GOMEMLIMIT:-600MiB}"
  go mod tidy
  git diff --exit-code go.mod go.sum
  go generate ./...
  git diff --exit-code internal/apiclient/generated.go
  golangci-lint run --timeout=10m
  lint_boundaries
  go vet ./...
  CGO_ENABLED=1 go test -race -count=1 -coverprofile=coverage.out ./...
  grep -v -E "internal/apiclient/generated\.go|cmd/|internal/service/|_windows\.go:" \
    coverage.out > coverage.filtered.out
  total="$(go tool cover -func=coverage.filtered.out | tail -1 | awk '{print $3}' | tr -d '%')"
  awk -v total="$total" 'BEGIN { exit !(total >= 65) }' || fail "coverage_below_gate total=${total}"
  go build -o /dev/null ./cmd/dumpagent
  printf 'gate=passed coverage=%s\n' "$total"
}

cmd_build() {
  local release zip dist
  local -a dry
  require_env TAG CNESDATA_RELEASES_PUBLIC_BASE_URL
  use_toolchain
  release="$(version)"
  zip="$(version zip)"
  dist="${PWD}/${OUT}/dist"
  mkdir -p "$dist"
  (
    cd "${SRC}/apps/dump_agent_go"
    CGO_ENABLED=0 GOOS=windows GOARCH=amd64 go build -trimpath \
      -ldflags="-s -w -X main.Version=${release}" -o "${dist}/dumpagent.exe" ./cmd/dumpagent
  )
  (
    cd "$dist"
    zip -j "$zip" dumpagent.exe
    sha256sum "$zip" > "${zip}.sha256"
  )
  mapfile -t dry < <(dry_args)
  py -m deploy.dumpagent.release manifest --tag "$TAG" --zip "${dist}/${zip}" \
    --base-url "$CNESDATA_RELEASES_PUBLIC_BASE_URL" \
    --repository-url "https://github.com/${REPOSITORY}" \
    --min-supported-file "${SRC}/apps/dump_agent_go/MIN_SUPPORTED_VERSION" \
    --out "${dist}/release.json" "${dry[@]}"
  cat "${dist}/release.json"
}

cmd_github_draft() {
  require_env GITHUB_TOKEN
  py -m deploy.dumpagent.github draft --repository "$REPOSITORY" --tag "$TAG" \
    --dist "${OUT}/dist"
}

cmd_r2_upload() {
  local -a dry
  r2_env
  mapfile -t dry < <(dry_args)
  py -m deploy.dumpagent.r2 upload --bucket "$CNESDATA_RELEASES_BUCKET" --tag "$TAG" \
    --dist "${OUT}/dist" "${dry[@]}"
}

cmd_r2_channel() {
  [ "${DRY_RUN:-true}" = false ] || fail "channel=dry_run"
  r2_env
  py -m deploy.dumpagent.r2 promote --bucket "$CNESDATA_RELEASES_BUCKET" --tag "$TAG"
}

cmd_github_undraft() {
  require_env GITHUB_TOKEN
  py -m deploy.dumpagent.github undraft --repository "$REPOSITORY" --tag "$TAG"
}

cmd_cleanup() { git worktree remove --force "$SRC" 2>/dev/null || true; }

case "${1:-}" in
  resolve | preflight | gate | build | cleanup) "cmd_$1" ;;
  github-draft | r2-upload | r2-channel | github-undraft) "cmd_${1//-/_}" ;;
  *) fail "usage: dumpagent.sh <step>" ;;
esac
