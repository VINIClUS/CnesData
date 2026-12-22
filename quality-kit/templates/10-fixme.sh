#!/usr/bin/env bash
# Example check: no new FIXME marker in the files git lists; legacy only shrinks.
set -euo pipefail
# shellcheck source=/dev/null
source "$(dirname "$0")/../lib.sh"

current="$(mktemp)"
trap 'rm -f "$current"' EXIT

{
  git -c core.quotePath=false grep --untracked --no-line-number -I -o -w FIXME -- \
    . ':(exclude)scripts/quality' ':(exclude)quality' || [ $? -eq 1 ]
} | sed 's/:FIXME$/::fixme-marker::file/' >"$current"
ratchet_run violations fixme "$current"
