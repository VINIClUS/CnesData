"""CLI do gate de ciclos: uma chave de ratchet por aresta de componente dentro de um ciclo."""

from __future__ import annotations

import sys
from pathlib import Path, PurePath
from typing import TYPE_CHECKING

from scripts.quality.fitness.metrics import cycle_edges
from scripts.quality.fitness.python import (
    declared_namespaces,
    load_graph,
    missing_packages,
    module_name,
)

if TYPE_CHECKING:
    from collections.abc import Sequence

    from scripts.quality.fitness.metrics import Graph

_EXIT_CONFIG = 2
_SRC = "src"
_INIT = "__init__"
NAMESPACES = Path("quality/fitness-namespaces.txt")


def _paths(raw: str) -> list[str]:
    return sorted(path for path in raw.split("\0") if path.strip())


def _import_roots(paths: Sequence[str]) -> None:
    roots = {
        str(Path(*PurePath(path).parts[: PurePath(path).parts.index(_SRC) + 1]).resolve())
        for path in paths
        if _SRC in PurePath(path).parts
    }
    sys.path[:0] = sorted(roots - set(sys.path))


class NamespacePackageError(Exception):
    """Namespace não declarado, entrada sem motivo ou obsoleta: o grafo daria falso verde."""


def _namespaces(paths: Sequence[str]) -> dict[str, str]:
    text = NAMESPACES.read_text(encoding="utf-8") if NAMESPACES.is_file() else ""
    try:
        declared = declared_namespaces(text)
    except ValueError as error:
        fix = 'fix="<diretório> <motivo>"'
        raise NamespacePackageError([f"fitness_namespace_entry {error} {fix}"]) from error
    missing = missing_packages(paths)
    undeclared = f'fix="crie __init__.py ou declare em {NAMESPACES}"'
    stale = f'fix="remova de {NAMESPACES}"'
    problems = [
        f"fitness_namespace_package dir={directory} {undeclared}"
        for directory in missing
        if directory not in declared
    ] + [
        f"fitness_namespace_stale dir={directory} {stale}"
        for directory in sorted(declared)
        if directory not in missing
    ]
    if problems:
        raise NamespacePackageError(problems)
    return {module_name(f"{directory}/{_INIT}.py")[0]: directory for directory in declared}


def repo_graph(paths: Sequence[str]) -> tuple[Graph, dict[str, str]]:
    """Returns: grafo dos módulos em `paths` e o diretório de cada componente.
    Raises: NamespacePackageError com diretório de `src` fora do grafo.
    """
    namespaces = _namespaces(paths)
    named = {path: module_name(path) for path in paths}
    path_of = {
        name: PurePath(path).parent.as_posix() for path, (name, init) in named.items() if init
    }
    roots = {name for name in path_of if "." not in name} | namespaces.keys()
    path_of |= namespaces
    _import_roots(paths)
    return load_graph(sorted(roots), frozenset(path_of)), path_of


def cycle_keys(paths: Sequence[str]) -> list[str]:
    """Returns: uma chave `componente::component-cycle::importado` por aresta em ciclo."""
    graph, path_of = repo_graph(paths)
    return [
        f"{path_of[source]}::component-cycle::{target}" for source, target in cycle_edges(graph)
    ]


def main() -> int:
    """Args: caminhos `.py` separados por NUL no stdin.
    Returns: 0 com as chaves no stdout; 2 com diretório de `src` sem `__init__.py` fora de
    `quality/fitness-namespaces.txt`, ou com entrada dessa lista sem motivo ou obsoleta.
    """
    try:
        keys = cycle_keys(_paths(sys.stdin.read()))
    except NamespacePackageError as error:
        sys.stderr.write("".join(f"{problem}\n" for problem in error.args[0]))
        return _EXIT_CONFIG
    sys.stdout.write("".join(f"{key}\n" for key in keys))
    return 0


if __name__ == "__main__":
    sys.exit(main())
