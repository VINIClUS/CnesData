#!/usr/bin/env bash
# Ordem aleatória (pytest-randomly) para expor dependência de ordem entre testes.
set -euo pipefail
uv run --no-build pytest -q -p randomly -p no:cacheprovider \
  packages/cnes_domain packages/cnes_infra apps/ \
  -m "not integration and not bigquery and not e2e and not stress and not soak and not spike \
and not windows_only and not dynamodb_local and not s3_integration and not floci and not stripe"
