#!/usr/bin/env bash
# Guarantees no new unused file, export, type or dependency in apps/web_dashboard (knip pinned
# by bun.lock, run on the bun runtime so the runner's Node does not matter); legacy shrinks. Tests
# count as usage. Suppressed issues become suppressed-<type> keys. A missing bun or knip install
# fails the check instead of skipping it.
set -euo pipefail
# shellcheck source=scripts/quality/lib.sh
source "$(dirname "$0")/../lib.sh"

app=apps/web_dashboard
if ! command -v bun >/dev/null 2>&1 || [ ! -x "$app/node_modules/.bin/knip" ]; then
  printf 'dead_code_toolchain_missing tool=knip fix="cd %s && bun install --frozen-lockfile"\n' \
    "$app" >&2
  exit 2
fi

raw="$(mktemp)"
current="$(mktemp)"
trap 'rm -f "$raw" "$current"' EXIT

(cd "$app" && bun run --silent codegen >&2)
rc=0
(cd "$app" && bun --bun run --silent knip --reporter json) >"$raw" || rc=$?
if [ "$rc" -gt 1 ]; then
  cat "$raw"
  exit "$rc"
fi
uv run --no-build python -m scripts.quality.adapters.knip "$app" <"$raw" >"$current"
ratchet_run violations dead-code-web "$current"
