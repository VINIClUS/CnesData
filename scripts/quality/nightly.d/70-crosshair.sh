#!/usr/bin/env bash
# Guarantees CrossHair finds no new counterexample to the icontract contracts of the pure scalar
# functions of cnes_domain; each listed target gets CROSSHAIR_BUDGET CPU seconds per condition.
# A seeded broken contract must be found first, and a crash, a wall-clock timeout or a listed
# target CrossHair no longer analyzes fails the check (rc=2) instead of passing with no keys.
# The scalar property tests also run under the hypothesis-crosshair backend.
set -euo pipefail
# shellcheck source=scripts/quality/lib.sh
source "$(dirname "$0")/../lib.sh"

budget="${CROSSHAIR_BUDGET:-20}"
properties=(
  tests/negative/test_cpf_strategies.py
  tests/negative/test_cns_strategies.py
  tests/negative/test_competencia_out_of_bounds.py
  tests/negative/test_tenant_id_wrong_length.py
  packages/cnes_domain/tests/test_types.py
)
current="$(mktemp)"
trap 'rm -f "$current"' EXIT

uv run --no-build python -m scripts.quality.adapters.crosshair --budget "$budget" >"$current"
contracts_rc=0
ratchet_run violations crosshair "$current" || contracts_rc=$?
properties_rc=0
HYPOTHESIS_PROFILE=crosshair uv run --no-build pytest -q -p no:cacheprovider "${properties[@]}" ||
  properties_rc=$?
printf 'crosshair_done contracts_rc=%s properties_rc=%s\n' "$contracts_rc" "$properties_rc"
[[ "$contracts_rc" -eq 0 ]] || exit "$contracts_rc"
exit "$properties_rc"
