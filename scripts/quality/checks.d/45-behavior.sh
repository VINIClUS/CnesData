#!/usr/bin/env bash
# Behavior: control-plane state machine, delta differential, Go->Python delta golden and the
# data-plane fixture verifier pass under the derandomized Hypothesis "ci" profile.
set -euo pipefail
HYPOTHESIS_PROFILE=ci uv run --no-build pytest -q -p no:cacheprovider \
  tests/model tests/differential scripts/verify_data_plane_fixtures_test.py
