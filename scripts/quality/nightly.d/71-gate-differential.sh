#!/usr/bin/env bash
# Random differential of the environment gate: pure transitions, the DynamoDB adapter and the
# product frame of the canary run the same command sequences under moto and must agree on every
# return and observed state; a divergence is shrunk to a minimal sequence. The seed is logged.
set -euo pipefail
seed="${GATE_DIFFERENTIAL_SEED:-$(( (RANDOM << 15) | RANDOM ))}"
sequences="${GATE_DIFFERENTIAL_SEQUENCES:-1000}"
printf 'gate_differential_seed=%s sequences=%s reproduce="GATE_DIFFERENTIAL_SEED=%s GATE_DIFFERENTIAL_SEQUENCES=%s bash %s"\n' \
  "$seed" "$sequences" "$seed" "$sequences" "$0"
GATE_DIFFERENTIAL_SEED="$seed" GATE_DIFFERENTIAL_SEQUENCES="$sequences" \
  uv run --no-build pytest -q -p no:cacheprovider \
  packages/cnes_infra/tests/contracts/test_environment_gate_differential.py
