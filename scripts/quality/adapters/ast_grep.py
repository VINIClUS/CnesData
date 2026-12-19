"""Converte `ast-grep scan --json=stream` em chaves de ratchet por função envolvente."""

from __future__ import annotations

import json
import sys
from pathlib import Path, PurePath
from typing import cast

from scripts.quality.check_limits import symbol_at


def keys(stream: str, root: Path) -> list[str]:
    """Args: um match JSON por linha; raiz relativa aos caminhos do scan.
    Returns: chaves `path::regra::qualname` ordenadas (`<module>` fora de função).
    """
    sources: dict[str, str] = {}
    found: list[str] = []
    for line in filter(None, (raw.strip() for raw in stream.splitlines())):
        match = cast("dict[str, object]", json.loads(line))
        path = PurePath(str(match["file"])).as_posix()
        if path not in sources:
            sources[path] = (root / path).read_text(encoding="utf-8")
        start = cast("dict[str, dict[str, int]]", match["range"])["start"]["line"]
        found.append(f"{path}::{match['ruleId']}::{symbol_at(sources[path], start + 1)}")
    return sorted(found)


if __name__ == "__main__":
    sys.stdout.write("".join(f"{key}\n" for key in keys(sys.stdin.read(), Path.cwd())))
