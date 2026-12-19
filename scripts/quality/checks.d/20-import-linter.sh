#!/usr/bin/env bash
# Import boundaries: every .importlinter contract blocks directly, no ratchet or baseline.
set -euo pipefail

uv run --no-build lint-imports --no-logo --no-cache .importlinter
