#!/usr/bin/env bash
# Every central_api OpenAPI operation answers without 5xx and as documented (wide random sample).
# The seed reaches schemathesis through API_FUZZ_SEED (its per-test seed overrides Hypothesis'
# --hypothesis-seed); it is always logged, and the printed command replays the same cases.
set -euo pipefail
export API_FUZZ_MAX_EXAMPLES="${API_FUZZ_MAX_EXAMPLES:-300}"
export API_FUZZ_SEED="${API_FUZZ_SEED:-$(((RANDOM << 15) | RANDOM))}"
reproduce="API_FUZZ_SEED=$API_FUZZ_SEED API_FUZZ_MAX_EXAMPLES=$API_FUZZ_MAX_EXAMPLES bash $0"
printf 'api_fuzz_seed=%s examples=%s reproduce="%s"\n' \
  "$API_FUZZ_SEED" "$API_FUZZ_MAX_EXAMPLES" "$reproduce"
uv run --no-build pytest -q -p no:cacheprovider tests/api_fuzz
