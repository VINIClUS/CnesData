#!/usr/bin/env bash
# Mutation score (mutmut) per module of cnes_domain and data_processor/pipeline cannot drop by
# more than 1 point; any edit to a module changes its mutant count and moves the score a little.
# mutmut names mutants by the path under its run dir and only puts mutants/{.,src,source} on
# sys.path, so each shard runs in a stage with the package copied to src/<pkg>; from the repo
# root the editable install would make the tests import the original source. Before scoring,
# a mutant seeded by hand in the shard's canary must die in mutmut's stats run.
# MUTMUT_SHARD picks one shard (CI matrix); the baseline holds every shard, and the keys of the
# shards not run pass through unchanged. QUALITY_SKIP_MUTATION=1 hands it to its own CI job.
set -euo pipefail
# shellcheck source=scripts/quality/lib.sh
source "$(dirname "$0")/../lib.sh"

if [ "${QUALITY_SKIP_MUTATION:-0}" = "1" ]; then
  printf 'quality_check_delegated name=30-mutmut reason=QUALITY_SKIP_MUTATION\n'
  exit 0
fi

root="$(pwd)"
shards="${MUTMUT_SHARD:-cnes_domain data_processor}"
children="${MUTMUT_MAX_CHILDREN:-$(nproc)}"
baseline="quality/baselines/mutmut.json"
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT
adapter=(uv run --no-build python -m scripts.quality.adapters.mutmut)
current="$work/current.txt"
: >"$current"

mutmut_in() {
  (cd "$1" && uv run --project "$root" --no-build mutmut "${@:2}")
}

fail_with_log() {
  tail -n 60 "$1" | tr '\r' '\n' | tail -n 60
  printf 'mutmut_failed step=%s log_tail_above=1\n' "$2"
  exit 2
}

run_shard() {
  local shard="$1" pattern="$1.*" seeded="$work/seed-$1" stage="$work/run-$1"
  "${adapter[@]}" stage --dest "$seeded"
  "${adapter[@]}" seed --shard "$shard" --dest "$seeded"
  mutmut_in "$seeded" run --max-children "$children" "$pattern" >"$seeded.log" 2>&1 || true
  if ! "${adapter[@]}" seed-check --shard "$shard" <"$seeded.log"; then
    fail_with_log "$seeded.log" "seed-$shard"
  fi
  printf 'mutmut_seed_killed shard=%s\n' "$shard"
  "${adapter[@]}" stage --dest "$stage"
  local started
  started="$(date +%s)"
  mutmut_in "$stage" run --max-children "$children" "$pattern" >"$stage.log" 2>&1 ||
    fail_with_log "$stage.log" "run-$shard"
  printf 'mutmut_shard_done shard=%s elapsed=%s\n' "$shard" "$(($(date +%s) - started))"
  mutmut_in "$stage" results --all true >"$stage.results"
  "${adapter[@]}" scores --shard "$shard" <"$stage.results" >>"$current"
}

shard_args=()
for shard in $shards; do
  run_shard "$shard"
  shard_args+=(--shard "$shard")
done
if [ -f "$baseline" ]; then
  "${adapter[@]}" passthrough "${shard_args[@]}" <"$baseline" >>"$current"
fi
sed 's/^/mutmut_score /' "$current"
ratchet_run scores mutmut "$current" --tolerance 1.0
