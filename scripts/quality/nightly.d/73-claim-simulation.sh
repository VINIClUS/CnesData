#!/usr/bin/env bash
# Seeded simulation of workers over job/unit claims and the outbox on the DynamoDB adapter under
# moto, with lost responses, lease expiry, duplicate delivery and clock skew; a violated invariant
# is shrunk to a minimal trace. The seed is logged.
set -euo pipefail
seed="${CLAIM_SIMULATION_SEED:-$(( (RANDOM << 15) | RANDOM ))}"
sequences="${CLAIM_SIMULATION_SEQUENCES:-600}"
printf 'claim_simulation_seed=%s sequences=%s reproduce="CLAIM_SIMULATION_SEED=%s CLAIM_SIMULATION_SEQUENCES=%s bash %s"\n' \
  "$seed" "$sequences" "$seed" "$sequences" "$0"
CLAIM_SIMULATION_SEED="$seed" CLAIM_SIMULATION_SEQUENCES="$sequences" \
  uv run --no-build pytest -q -p no:cacheprovider \
  packages/cnes_infra/tests/contracts/test_claim_simulation.py -k "invariantes"
