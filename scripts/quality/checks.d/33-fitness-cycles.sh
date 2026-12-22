#!/usr/bin/env bash
# Guarantees no new import cycle between Python components (one per package) in packages/*/src
# and apps/*/src; legacy cycles only shrink. One key per component edge inside a cycle, so one
# more import along an edge already in a cycle does not regress. Runtime imports only:
# TYPE_CHECKING-only edges are ignored, and a package __init__ importing its own subpackages is
# not coupling.
set -euo pipefail
# shellcheck source=scripts/quality/lib.sh
source "$(dirname "$0")/../lib.sh"

current="$(mktemp)"
trap 'rm -f "$current"' EXIT

git -c core.quotePath=false ls-files -z --cached --others --exclude-standard -- \
  ':(glob)packages/*/src/**/*.py' ':(glob)apps/*/src/**/*.py' |
  uv run --no-build python -m scripts.quality.fitness >"$current"
ratchet_run violations fitness-cycles "$current"
