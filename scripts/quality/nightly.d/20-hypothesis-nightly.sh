#!/usr/bin/env bash
# Hypothesis volume: the behavior suites under the "nightly" profile (1000 examples, fresh seed
# each run; a failure prints the @reproduce_failure blob).
set -euo pipefail
HYPOTHESIS_PROFILE=nightly uv run --no-build pytest -q -p no:cacheprovider \
  --hypothesis-show-statistics tests/model tests/differential
