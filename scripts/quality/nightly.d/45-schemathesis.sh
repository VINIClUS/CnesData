#!/usr/bin/env bash
# Every central_api OpenAPI operation answers without 5xx and as documented (wide random sample).
# The seed is always logged; reproduce with the printed command.
set -euo pipefail
examples="${API_FUZZ_MAX_EXAMPLES:-300}"
seed="${API_FUZZ_SEED:-$(((RANDOM << 15) | RANDOM))}"
printf 'api_fuzz_seed=%s examples=%s reproduce="API_FUZZ_SEED=%s API_FUZZ_MAX_EXAMPLES=%s bash %s"\n' \
  "$seed" "$examples" "$seed" "$examples" "$0"
API_FUZZ_MAX_EXAMPLES="$examples" uv run --no-build pytest -q -p no:cacheprovider \
  --hypothesis-seed="$seed" tests/api_fuzz
