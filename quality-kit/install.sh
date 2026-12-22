#!/usr/bin/env bash
# Copies the quality ratchet at this repo's HEAD into <target-repo>; never overwrites.
set -euo pipefail

target="${1:?usage: install.sh <target-repo>}"
kit="$(cd "$(dirname "$0")" && pwd -P)"
source_repo="$(git -C "$kit" rev-parse --show-toplevel)"
target="$(cd "$target" && pwd -P)"
if [ "$(git -C "$target" rev-parse --show-toplevel 2>/dev/null)" != "$target" ]; then
  printf 'quality_kit_target_invalid path=%s expected=git_repo_root\n' "$target" >&2
  exit 2
fi

core=(ratchet.py lib.sh run_checks.sh)
templates=(00-selftest.sh 10-fixme.sh)
keep=(scripts/quality/nightly.d/.gitkeep quality/baselines/.gitkeep)
destinations=("${keep[@]}")
for name in "${core[@]}"; do destinations+=("scripts/quality/$name"); done
for name in "${templates[@]}"; do destinations+=("scripts/quality/checks.d/$name"); done
for path in "${destinations[@]}"; do
  if [ -e "$target/$path" ] || [ -L "$target/$path" ]; then
    printf 'quality_kit_refused reason=exists path=%s\n' "$path" >&2
    exit 1
  fi
done

for path in "${destinations[@]}"; do mkdir -p "$(dirname "$target/$path")"; done
for name in "${core[@]}"; do
  git -C "$source_repo" show "HEAD:scripts/quality/$name" >"$target/scripts/quality/$name"
done
chmod +x "$target/scripts/quality/run_checks.sh"
for name in "${templates[@]}"; do
  cp "$kit/templates/$name" "$target/scripts/quality/checks.d/$name"
done
for path in "${keep[@]}"; do : >"$target/$path"; done
printf 'quality_kit_installed target=%s source_sha=%s\n' \
  "$target" "$(git -C "$source_repo" rev-parse HEAD)"
