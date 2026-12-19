"""Converte a saída JSON de `ruff check` em chaves de ratchet por função envolvente."""

from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import cast

from scripts.quality.check_limits import symbol_at

_SYNTAX_CODES = frozenset({None, "invalid-syntax"})


def _relative(filename: str, root: Path) -> str:
    path = Path(filename)
    if path.is_absolute():
        path = path.resolve().relative_to(root.resolve())
    return path.as_posix()


def keys(payload: str, root: Path) -> list[str]:
    """Args: JSON de `ruff check --output-format json`; raiz do repositório.
    Returns: chaves `path::código::qualname` ordenadas (`<module>` fora de função).
    Raises: ValueError se o ruff reportou erro de sintaxe.
    """
    sources: dict[str, str] = {}
    found: list[str] = []
    for record in cast("list[dict[str, object]]", json.loads(payload)):
        path = _relative(str(record["filename"]), root)
        if record.get("code") in _SYNTAX_CODES:
            raise ValueError(f"ruff_syntax_error path={path}")
        if path not in sources:
            sources[path] = (root / path).read_text(encoding="utf-8")
        row = cast("dict[str, int]", record["location"])["row"]
        found.append(f"{path}::{record['code']}::{symbol_at(sources[path], row)}")
    return sorted(found)


if __name__ == "__main__":
    sys.stdout.write("".join(f"{key}\n" for key in keys(sys.stdin.read(), Path.cwd())))
