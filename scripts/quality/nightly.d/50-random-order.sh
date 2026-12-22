#!/usr/bin/env bash
# Random test order (pytest-randomly) to expose order dependence; the seed is always logged.
set -euo pipefail
seed="${RANDOM_ORDER_SEED:-$(( (RANDOM << 15) | RANDOM ))}"
printf 'random_order_seed=%s reproduce="RANDOM_ORDER_SEED=%s bash %s"\n' "$seed" "$seed" "$0"
uv run --no-build pytest -q -p randomly -p no:cacheprovider --randomly-seed="$seed" \
  packages/cnes_domain packages/cnes_infra apps/ \
  -m "not integration and not bigquery and not e2e and not stress and not soak and not spike \
and not windows_only and not dynamodb_local and not s3_integration and not floci and not stripe"
