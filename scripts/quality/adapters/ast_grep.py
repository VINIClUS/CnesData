"""Converte `ast-grep scan --json=stream` e supressões inline em chaves de ratchet."""

from __future__ import annotations

import io
import json
import logging
import os
import shutil
import subprocess
import sys
import tempfile
import tokenize
from collections import Counter
from pathlib import Path, PurePath
from typing import TYPE_CHECKING, cast

from scripts.quality.check_limits import stdin_paths, symbol_at

if TYPE_CHECKING:
    from collections.abc import Sequence

logger = logging.getLogger("ast_grep")

_SUPPRESSION = "ast-grep-ignore"
_CONFIG = "sgconfig.yml"
_EXIT_OK = 0
_EXIT_CONFIG = 2
_WHOLE_FILE_FIX = (
    "remova o comentario da 1a linha; use ast-grep-ignore inline na linha anterior a cada match"
)

type _Match = tuple[str, str, int, int, int, int]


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


def whole_file_ignore(source: str) -> bool:
    """Returns: True se a 1a linha é um comentário ast-grep-ignore seguido de linha em branco."""
    lines = source.splitlines()
    if len(lines) < 2 or not lines[0].lstrip().startswith("#"):
        return False
    return _SUPPRESSION in lines[0] and not lines[1].strip()


def _comments(source: str) -> list[tokenize.TokenInfo]:
    if _SUPPRESSION not in source:
        return []
    tokens = tokenize.generate_tokens(io.StringIO(source).readline)
    return [
        token for token in tokens if token.type == tokenize.COMMENT and _SUPPRESSION in token.string
    ]


def _neutralized(source: str, comments: list[tokenize.TokenInfo]) -> str:
    lines = source.splitlines(keepends=True)
    for comment in comments:
        row, start = comment.start
        end = comment.end[1]
        line = lines[row - 1]
        lines[row - 1] = f"{line[:start]}{' ' * (end - start)}{line[end:]}"
    return "".join(lines)


def _ast_grep() -> str:
    search = os.pathsep.join([str(Path(sys.executable).parent), os.environ.get("PATH", "")])
    binary = shutil.which("ast-grep", path=search)
    if binary is None:
        raise FileNotFoundError("ast_grep_missing")
    return binary


def _match(line: str) -> _Match:
    record = cast("dict[str, object]", json.loads(line))
    span = cast("dict[str, dict[str, int]]", record["range"])
    start, end = span["start"], span["end"]
    path = PurePath(str(record["file"])).as_posix()
    return (path, str(record["ruleId"]), start["line"], start["column"], end["line"], end["column"])


def _scan(root: Path, config: Path, paths: Sequence[str]) -> Counter[_Match]:
    command = [_ast_grep(), "scan", "-c", str(config), "--json=stream", *paths]
    result = subprocess.run(command, cwd=root, capture_output=True, text=True, check=True)
    return Counter(_match(line) for line in result.stdout.splitlines() if line.strip())


def hidden_keys(paths: Sequence[str], root: Path, config: Path) -> list[str]:
    """Args: caminhos relativos a `root`; `sgconfig.yml` com as regras.
    Returns: uma chave `path::ast-grep-ignore::qualname` por match que uma supressão esconde.
    """
    sources = {path: (root / path).read_text(encoding="utf-8") for path in paths}
    suppressed = {path: _comments(source) for path, source in sources.items()}
    targets = [path for path, comments in suppressed.items() if comments]
    if not targets:
        return []
    with tempfile.TemporaryDirectory() as scratch:
        for path in targets:
            copy = Path(scratch, path)
            copy.parent.mkdir(parents=True, exist_ok=True)
            copy.write_text(_neutralized(sources[path], suppressed[path]), encoding="utf-8")
        hidden = _scan(Path(scratch), config, targets) - _scan(root, config, targets)
    found: list[str] = []
    for (path, _rule, line, *_span), count in hidden.items():
        found.extend([f"{path}::{_SUPPRESSION}::{symbol_at(sources[path], line + 1)}"] * count)
    return sorted(found)


def _suppressed_keys() -> list[str] | None:
    root = Path.cwd()
    paths = [PurePath(path).as_posix() for path in stdin_paths()]
    offenders = [
        path for path in paths if whole_file_ignore((root / path).read_text(encoding="utf-8"))
    ]
    for path in offenders:
        logger.error('ast_grep_whole_file_ignore path=%s fix="%s"', path, _WHOLE_FILE_FIX)
    if offenders:
        return None
    return hidden_keys(paths, root, root / _CONFIG)


def main(argv: Sequence[str] | None = None) -> int:
    """Args: `--suppressions` lê caminhos (NUL) da entrada padrão; sem flag, o stream do scan.
    Returns: 0 com as chaves ordenadas no stdout; 2 se há ast-grep-ignore de arquivo inteiro.
    """
    args = sys.argv[1:] if argv is None else argv
    if "--suppressions" not in args:
        found = keys(sys.stdin.read(), Path.cwd())
    elif (suppressed := _suppressed_keys()) is not None:
        found = suppressed
    else:
        return _EXIT_CONFIG
    sys.stdout.write("".join(f"{key}\n" for key in sorted(found)))
    return _EXIT_OK


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(message)s", stream=sys.stderr)
    sys.exit(main())
