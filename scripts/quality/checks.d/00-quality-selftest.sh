#!/usr/bin/env bash
# Testes do próprio ferramental de qualidade (ratchet, adapters, regras, codemods).
set -euo pipefail
uv run --no-build pytest -q -p no:cacheprovider tests/quality
