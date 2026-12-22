"""Converte `deadcode -json` de vários GOOS em chaves de ratchet de função Go inalcançável."""

from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import TYPE_CHECKING, cast

if TYPE_CHECKING:
    from collections.abc import Iterable, Sequence

_RULE = "unreachable-func"

type Run = tuple[str, Iterable[Path]]


def _reported(payload: str, module: Path) -> set[tuple[Path, str]]:
    packages = cast("list[dict[str, object]] | None", json.loads(payload or "null")) or []
    found: set[tuple[Path, str]] = set()
    for package in packages:
        for func in cast("list[dict[str, object]]", package.get("Funcs") or []):
            position = cast("dict[str, object]", func["Position"])
            found.add(((module / str(position["File"])).resolve(), str(func["Name"])))
    return found


def keys(runs: Sequence[Run], module: Path, prefix: str) -> list[str]:
    """Args: por GOOS, a saída de `deadcode -json` e os arquivos .go compilados; raiz do módulo.
    Returns: chaves `prefix/arquivo::unreachable-func::Nome` das funções mortas em todo GOOS
    que compila o arquivo delas.
    """
    builds = [(_reported(payload, module), {p.resolve() for p in files}) for payload, files in runs]
    candidates = set().union(*(reported for reported, _files in builds))
    dead = [
        (path, name)
        for path, name in candidates
        if all((path, name) in reported or path not in files for reported, files in builds)
    ]
    root = module.resolve()
    return sorted(f"{prefix}/{path.relative_to(root).as_posix()}::{_RULE}::{n}" for path, n in dead)


def _run(payload: str, files: str) -> Run:
    listed = Path(files).read_text(encoding="utf-8").splitlines()
    return Path(payload).read_text(encoding="utf-8"), [Path(line) for line in listed if line]


def main(argv: Sequence[str] | None = None) -> int:
    """Args: caminho do módulo, depois pares `<deadcode.json> <arquivos.txt>`, um por GOOS.
    Returns: 0 com as chaves no stdout.
    """
    args = sys.argv[1:] if argv is None else argv
    prefix, pairs = args[0], args[1:]
    runs = [_run(pairs[index], pairs[index + 1]) for index in range(0, len(pairs), 2)]
    sys.stdout.write("".join(f"{key}\n" for key in keys(runs, Path(prefix), prefix)))
    return 0


if __name__ == "__main__":
    sys.exit(main())
