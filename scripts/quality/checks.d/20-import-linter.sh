#!/usr/bin/env bash
# Fronteiras de import: todo contrato do .importlinter bloqueia direto, sem ratchet nem baseline.
set -euo pipefail

uv run --no-build lint-imports --no-logo --no-cache .importlinter
