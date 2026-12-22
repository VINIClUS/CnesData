#!/usr/bin/env bash
# TLA+ models of the control plane pass under TLC and every mutant fails as declared.
set -euo pipefail
bash scripts/quality/tlc.sh formal/control_plane
