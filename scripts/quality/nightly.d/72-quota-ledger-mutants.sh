#!/usr/bin/env bash
# Full kill matrix of the quota ledger contract under moto: the mutant of each case (a wire edit
# or a patch of one ledger function) must be killed by that case and by no other one. The fast
# suite runs the same test against the case and its 2 next neighbours in the catalog.
set -euo pipefail
QUOTA_LEDGER_MUTANT_SAMPLE=all uv run --no-build pytest -q -p no:cacheprovider -n auto \
  -k "mutante" packages/cnes_infra/tests/contracts/test_quota_ledger_contract.py
