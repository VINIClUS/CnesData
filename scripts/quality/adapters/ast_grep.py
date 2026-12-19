"""Converte `ast-grep scan --json=stream` e supressões inline em chaves de ratchet."""

from __future__ import annotations

import io
import json
import sys
import tokenize
from pathlib import Path, PurePath
from typing import TYPE_CHECKING, cast

from scripts.quality.check_limits import stdin_paths, symbol_at

if TYPE_CHECKING:
    from collections.abc import Sequence

_SUPPRESSION = "ast-grep-ignore"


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


def suppressions(path: str, source: str) -> list[str]:
    """Args: caminho relativo e código-fonte Python.
    Returns: uma chave `path::ast-grep-ignore::qualname` por comentário de supressão.
    """
    if _SUPPRESSION not in source:
        return []
    tokens = tokenize.generate_tokens(io.StringIO(source).readline)
    lines = [
        token.start[0]
        for token in tokens
        if token.type == tokenize.COMMENT and _SUPPRESSION in token.string
    ]
    return sorted(f"{path}::{_SUPPRESSION}::{symbol_at(source, line)}" for line in lines)


def _suppressed_keys() -> list[str]:
    found: list[str] = []
    for path in stdin_paths():
        source = Path(path).read_text(encoding="utf-8")
        found.extend(suppressions(PurePath(path).as_posix(), source))
    return found


def main(argv: Sequence[str] | None = None) -> int:
    """Args: `--suppressions` lê caminhos (NUL) da entrada padrão; sem flag, o stream do scan.
    Returns: 0 com as chaves ordenadas no stdout.
    """
    args = sys.argv[1:] if argv is None else argv
    if "--suppressions" in args:
        found = _suppressed_keys()
    else:
        found = keys(sys.stdin.read(), Path.cwd())
    sys.stdout.write("".join(f"{key}\n" for key in sorted(found)))
    return 0


if __name__ == "__main__":
    sys.exit(main())
