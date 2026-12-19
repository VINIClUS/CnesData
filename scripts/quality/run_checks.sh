#!/usr/bin/env bash
# Executa todo <dir>/*.sh em ordem léxica; falha se algum falhar (sem parar no primeiro).
set -uo pipefail

dir="${1:?usage: run_checks.sh <dir>}"
if [ ! -d "$dir" ]; then
  printf 'quality_checks_dir_missing dir=%s\n' "$dir"
  exit 2
fi

failed=()
for check in "$dir"/*.sh; do
  [ -e "$check" ] || continue
  name="$(basename "$check" .sh)"
  started="$(date +%s)"
  if bash "$check"; then rc=0; else rc=$?; fi
  printf 'quality_check name=%s rc=%s elapsed=%s\n' "$name" "$rc" "$(($(date +%s) - started))"
  if [ -n "${GITHUB_STEP_SUMMARY:-}" ]; then
    printf -- '- %s rc=%s\n' "$name" "$rc" >>"$GITHUB_STEP_SUMMARY"
  fi
  [ "$rc" -eq 0 ] || failed+=("$name")
done

if [ "${#failed[@]}" -gt 0 ]; then
  printf 'quality_checks_failed dir=%s checks=%s\n' "$dir" "${failed[*]}"
  exit 1
fi
