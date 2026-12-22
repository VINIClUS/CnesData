#!/usr/bin/env bash
# Tests for the quality tooling itself (ratchet, runner, adapters, rules, codemods).
set -euo pipefail
uv run --no-build pytest -q -p no:cacheprovider tests/quality
