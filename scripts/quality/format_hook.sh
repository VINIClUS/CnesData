#!/usr/bin/env bash
# Claude Code PostToolUse hook: ruff on the edited .py of this repo; silent and never blocking.
# F401 stays unfixed so an import added before its first use survives.
{
  root="$(cd "$(dirname "$0")/../.." && pwd -P)" || exit 0
  ruff="$root/.venv/bin/ruff"
  file="$(python3 -c 'import json,sys; print(json.load(sys.stdin)["tool_input"]["file_path"])')"
  [[ "$file" == *.py && -f "$file" && -x "$ruff" ]] || exit 0
  file="$(realpath -- "$file")"
  [[ "$file" == "$root"/* ]] || exit 0
  cd "$root" || exit 0
  timeout 10 "$ruff" check --fix --unfixable F401 --force-exclude --quiet -- "$file"
  timeout 10 "$ruff" format --force-exclude --quiet -- "$file"
} >/dev/null 2>&1
exit 0
