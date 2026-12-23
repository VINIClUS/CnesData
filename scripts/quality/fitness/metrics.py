"""Grafo de imports entre componentes e as arestas que fecham ciclo."""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Iterable, Mapping

type Edge = tuple[str, str]


@dataclass(frozen=True)
class Graph:
    """Pacotes (módulos `__init__`) e arestas importador -> importado entre módulos."""

    packages: frozenset[str]
    runtime: frozenset[Edge]

    def component(self, module: str) -> str:
        """Returns: o pacote do módulo (o próprio módulo, se for `__init__`)."""
        return module if module in self.packages else module.rpartition(".")[0]

    def crossing_modules(self) -> Iterable[tuple[str, str, str]]:
        """Returns: (módulo importador, seu componente, componente importado) entre distintos.

        O `__init__` que importa o próprio subpacote é fachada, não acoplamento.
        """
        for importer, imported in self.runtime:
            source, target = self.component(importer), self.component(imported)
            facade = importer in self.packages and imported.startswith(f"{importer}.")
            if source != target and not facade:
                yield importer, source, target

    def crossing(self) -> Iterable[Edge]:
        """Returns: arestas de componente entre componentes distintos."""
        return ((source, target) for _, source, target in self.crossing_modules())


def _reachable(start: str, adjacency: Mapping[str, set[str]]) -> set[str]:
    seen: set[str] = set()
    pending = [start]
    while pending:
        current = pending.pop()
        if current not in seen:
            seen.add(current)
            pending.extend(adjacency.get(current, ()))
    return seen


def cycle_edges(graph: Graph) -> list[Edge]:
    """Returns: arestas de componente que fecham ciclo, ordenadas."""
    edges = set(graph.crossing())
    adjacency: dict[str, set[str]] = defaultdict(set)
    for source, target in edges:
        adjacency[source].add(target)
    reach = {name: _reachable(name, adjacency) for name in adjacency}
    return sorted(
        (source, target) for source, target in edges if source in reach.get(target, set())
    )
