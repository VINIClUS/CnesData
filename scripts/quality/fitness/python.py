"""Adapter Python: nomes de módulo, namespaces declarados e grafo de imports pelo grimp."""

from __future__ import annotations

from pathlib import PurePath
from typing import TYPE_CHECKING

from scripts.quality.fitness.metrics import Graph

if TYPE_CHECKING:
    from collections.abc import Iterable, Sequence

_SRC = "src"
_INIT = "__init__"


def module_name(path: str) -> tuple[str, bool]:
    """Returns: nome do módulo a partir do caminho em `src` e se é `__init__` de pacote."""
    parts = list(PurePath(path).with_suffix("").parts)
    if _SRC in parts:
        parts = parts[parts.index(_SRC) + 1 :]
    package = parts[-1] == _INIT
    return ".".join(parts[:-1] if package else parts), package


def load_graph(roots: Sequence[str], packages: frozenset[str]) -> Graph:
    """Args: pacotes raiz importáveis e os nomes de pacote (`__init__`) do repo.
    Returns: arestas de runtime entre módulos do repo (sem os imports só de TYPE_CHECKING).
    """
    import grimp

    graph = grimp.build_graph(*roots, cache_dir=None, exclude_type_checking_imports=True)
    edges = frozenset(
        (module, imported)
        for module in graph.modules
        for imported in graph.find_modules_directly_imported_by(module)
    )
    return Graph(packages, edges)


def missing_packages(paths: Iterable[str]) -> list[str]:
    """Returns: diretórios de `src` com `.py` e sem `__init__.py`; o grimp só os enxerga como
    raiz declarada.
    """
    listed = {PurePath(path).as_posix() for path in paths}
    missing: set[str] = set()
    for path in listed:
        parts = PurePath(path).parts
        if _SRC not in parts:
            continue
        for end in range(parts.index(_SRC) + 2, len(parts)):
            directory = PurePath(*parts[:end]).as_posix()
            if f"{directory}/{_INIT}.py" not in listed:
                missing.add(directory)
    return sorted(missing)


def declared_namespaces(text: str) -> dict[str, str]:
    """Args: lista `<diretório> <motivo>` por linha; `#` comenta.
    Returns: diretório -> motivo.
    Raises: ValueError `line=<n>` para entrada sem motivo.
    """
    declared: dict[str, str] = {}
    for number, line in enumerate(text.splitlines(), start=1):
        entry = line.strip()
        if not entry or entry.startswith("#"):
            continue
        directory, _, reason = entry.partition(" ")
        if not reason.strip():
            raise ValueError(f"line={number}")
        declared[directory] = reason.strip()
    return declared
