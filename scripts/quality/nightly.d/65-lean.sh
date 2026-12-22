#!/usr/bin/env bash
# Lean model of the CDC replay: builds the proofs without sorry or added axioms and requires
# the committed JSON vectors to match what the model prints.
set -euo pipefail
model=formal/lean/CdcDelta
vectors="$PWD/tests/fixtures/lean_vectors/cdc_delta.json"
elan_home="${ELAN_HOME:-$HOME/.elan}"
elan_version=v4.2.4
elan_sha256=42b94d4244e8353142c456ec0e4ca6528fd898a6c604d4059f494e706e431f63
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT

if [[ ! -x "$elan_home/bin/lake" ]]; then
  archive="$work/elan.tar.gz"
  releases=https://github.com/leanprover/elan/releases/download
  curl --proto '=https' -fsSL -o "$archive" \
    "$releases/$elan_version/elan-x86_64-unknown-linux-gnu.tar.gz"
  printf '%s  %s\n' "$elan_sha256" "$archive" | sha256sum --check --quiet
  tar -xzf "$archive" -C "$work" elan-init
  ELAN_HOME="$elan_home" "$work/elan-init" -y --no-modify-path --default-toolchain none
fi
export PATH="$elan_home/bin:$PATH"

{
  printf 'import CdcDelta\n'
  {
    printf '%s\n' apply_compact apply_keys_nodup delete_wins last_upsert_wins
    sed -n 's/^theorem \([A-Za-z0-9_]*\).*/\1/p' "$model/CdcDelta/Proofs.lean"
  } | sort -u | sed 's/^/#print axioms CdcDelta./'
} >"$work/Axioms.lean"

cd "$model"
lake build --wfail
if ! report="$(lake env lean "$work/Axioms.lean" | tr '\n' ' ')"; then
  printf 'lean_axioms_failed output=%s\n' "$report"
  exit 1
fi
theorems="$(grep -c '^#print axioms' "$work/Axioms.lean")"
reported="$(grep -oE "depends on axioms: \[[^]]*\]|does not depend on any axioms" <<<"$report" |
  wc -l)"
added="$(grep -oE 'depends on axioms: \[[^]]*\]' <<<"$report" |
  sed 's/.*\[//; s/\]//' | tr ',' '\n' | tr -d ' ' |
  grep -vxE 'propext|Classical\.choice|Quot\.sound' | sort -u | tr '\n' ' ' || true)"
if [[ "$theorems" -eq 0 || "$reported" -ne "$theorems" || -n "$added" ]]; then
  printf 'lean_axioms_rejected theorems=%s reported=%s added=%s\n' \
    "$theorems" "$reported" "$added"
  exit 1
fi

lake exe vectors >"$work/vectors.json"
if ! cmp -s "$work/vectors.json" "$vectors"; then
  printf 'lean_vectors_stale file=%s update="cd %s && lake exe vectors >%s"\n' \
    "$vectors" "$model" "../../../tests/fixtures/lean_vectors/cdc_delta.json"
  exit 1
fi
printf 'lean_cdc_ok theorems=%s\n' "$theorems"
