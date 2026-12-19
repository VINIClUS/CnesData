"""Converte a saída JSON Lines de `ruff check` em chaves de ratchet por função envolvente."""

from __future__ import annotations

import json
import re
import sys
from pathlib import Path
from typing import cast

from scripts.quality.check_limits import symbol_at

_SYNTAX_CODES = frozenset({None, "invalid-syntax"})
_COMPLEXITY = re.compile(r"\((\d+) > (\d+)\)")


def _relative(filename: str, root: Path) -> str:
    path = Path(filename)
    if path.is_absolute():
        path = path.resolve().relative_to(root.resolve())
    return path.as_posix()


def _occurrences(record: dict[str, object], path: str) -> int:
    if record["code"] != "C901":
        return 1
    found = _COMPLEXITY.search(str(record["message"]))
    if found is None:
        raise ValueError(f"ruff_c901_message path={path}")
    return int(found.group(1)) - int(found.group(2))


def keys(payload: str, root: Path) -> list[str]:
    """Args: `ruff check --output-format json-lines` (uma ou mais invocações); raiz do repo.
    Returns: chaves `path::código::qualname` ordenadas; C901 repete por ponto acima do limite.
    Raises: ValueError se o ruff reportou erro de sintaxe ou C901 sem complexidade.
    """
    sources: dict[str, str] = {}
    found: list[str] = []
    for line in filter(None, (raw.strip() for raw in payload.splitlines())):
        record = cast("dict[str, object]", json.loads(line))
        path = _relative(str(record["filename"]), root)
        if record.get("code") in _SYNTAX_CODES:
            raise ValueError(f"ruff_syntax_error path={path}")
        if path not in sources:
            sources[path] = (root / path).read_text(encoding="utf-8")
        row = cast("dict[str, int]", record["location"])["row"]
        key = f"{path}::{record['code']}::{symbol_at(sources[path], row)}"
        found.extend([key] * _occurrences(record, path))
    return sorted(found)


if __name__ == "__main__":
    sys.stdout.write("".join(f"{key}\n" for key in keys(sys.stdin.read(), Path.cwd())))
