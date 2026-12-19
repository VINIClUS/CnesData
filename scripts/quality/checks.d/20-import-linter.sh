#!/usr/bin/env bash
# Fronteiras de import: cnes_domain sem infra/drivers/HTTP bloqueia direto; demais pelo ratchet.
set -euo pipefail
# shellcheck source=scripts/quality/lib.sh
source "$(dirname "$0")/../lib.sh"

blocking="dominio-sem-infra"
current="$(mktemp)"
trap 'rm -f "$current"' EXIT

uv run --no-build lint-imports --no-logo --no-cache --contract "$blocking" .importlinter
uv run --no-build python scripts/quality/adapters/import_linter.py \
  --config .importlinter --exclude "$blocking" >"$current"
ratchet_run violations import-linter "$current"
