"""Métricas de Martin por componente: acoplamento, instabilidade, abstração, distância e ciclos."""

from __future__ import annotations

import math
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Literal

if TYPE_CHECKING:
    from collections.abc import Iterable, Mapping

type Edge = tuple[str, str]
type Kind = Literal["componente", "main", "folha-idiomatica"]
type Zone = Literal["dor", "inutilidade", "sequência", "indefinida"]

_ZONE_DISTANCE = 0.5
_MAX_SCORE = 100.0
_SCORE_DIGITS = 2


@dataclass(frozen=True)
class Units:
    """Unidades de projeto de um componente; dados ficam fora de A, mas contam no relatório."""

    abstract: int = 0
    concrete: int = 0
    data: int = 0
    surface: int = 0
    statements: int = 0

    def __add__(self, other: Units) -> Units:
        return Units(
            self.abstract + other.abstract,
            self.concrete + other.concrete,
            self.data + other.data,
            self.surface + other.surface,
            self.statements + other.statements,
        )

    @property
    def total(self) -> int:
        """Returns: unidades que entram no denominador de A."""
        return self.abstract + self.concrete


@dataclass(frozen=True)
class Coupling:
    """Ca e Ce de Martin em módulos; type_only conta módulos com import só de TYPE_CHECKING."""

    afferent: int = 0
    efferent: int = 0
    type_only: int = 0


@dataclass(frozen=True)
class Component:
    name: str
    path: str
    coupling: Coupling
    units: Units
    kind: Kind = "componente"


@dataclass(frozen=True)
class Graph:
    """Pacotes (módulos `__init__`) e arestas importador -> importado entre módulos."""

    packages: frozenset[str]
    runtime: frozenset[Edge]
    type_only: frozenset[Edge] = field(default_factory=frozenset)

    def component(self, module: str) -> str:
        """Returns: o pacote do módulo (o próprio módulo, se for `__init__`)."""
        return module if module in self.packages else module.rpartition(".")[0]

    def crossing(self, edges: Iterable[Edge]) -> Iterable[tuple[Edge, Edge]]:
        """Returns: (aresta de módulo, aresta de componente) entre componentes distintos.

        O `__init__` que importa o próprio subpacote é fachada, não acoplamento.
        """
        for importer, imported in edges:
            source, target = self.component(importer), self.component(imported)
            facade = importer in self.packages and imported.startswith(f"{importer}.")
            if source != target and not facade:
                yield (importer, imported), (source, target)


def instability(coupling: Coupling) -> float | None:
    """Returns: Ce/(Ca+Ce), ou None sem acoplamento."""
    total = coupling.afferent + coupling.efferent
    return coupling.efferent / total if total else None


def abstractness(units: Units) -> float | None:
    """Returns: abstratos/(abstratos+concretos), ou None sem unidades."""
    return units.abstract / units.total if units.total else None


def distance(component: Component) -> float | None:
    """Returns: |A + I - 1|, ou None se A ou I é indefinido ou o tipo fica fora de D."""
    if component.kind != "componente":
        return None
    found_a, found_i = abstractness(component.units), instability(component.coupling)
    if found_a is None or found_i is None:
        return None
    return abs(found_a + found_i - 1)


def zone(component: Component) -> Zone:
    """Returns: zona de dor (estável e concreto), de inutilidade, sequência ou indefinida."""
    found = distance(component)
    if found is None:
        return "indefinida"
    if found < _ZONE_DISTANCE:
        return "sequência"
    stable_concrete = (abstractness(component.units) or 0) + (
        instability(component.coupling) or 0
    ) < 1
    return "dor" if stable_concrete else "inutilidade"


def score(component: Component) -> float | None:
    """Returns: 100*(1-D) com 2 casas, maior é melhor, ou None se D é indefinido."""
    found = distance(component)
    return None if found is None else round(_MAX_SCORE * (1 - found), _SCORE_DIGITS)


def depth(units: Units) -> float | None:
    """Returns: statements de implementação por ponto de superfície pública, ou None."""
    return units.statements / units.surface if units.surface else None


def gate_minimum(tolerance: float) -> int:
    """Returns: menor Ca+Ce (e nº de unidades) em que uma mudança move D até a tolerância."""
    return math.ceil(_MAX_SCORE / tolerance) - 1


def gated(component: Component, tolerance: float) -> bool:
    """Returns: se o componente tem D e massa para o ratchet de score."""
    minimum = gate_minimum(tolerance)
    coupled = component.coupling.afferent + component.coupling.efferent
    return (
        distance(component) is not None and coupled >= minimum and component.units.total >= minimum
    )


def measure_coupling(graph: Graph) -> dict[str, Coupling]:
    """Returns: Ca (módulos de fora que importam o componente) e Ce (módulos dele que importam
    fora) por componente, contando só arestas de runtime; type_only à parte, também em módulos.
    """
    afferent: dict[str, set[str]] = defaultdict(set)
    efferent: dict[str, set[str]] = defaultdict(set)
    for (importer, _), (source, target) in graph.crossing(graph.runtime):
        afferent[target].add(importer)
        efferent[source].add(importer)
    type_only: dict[str, set[str]] = defaultdict(set)
    for (importer, _), (source, _) in graph.crossing(graph.type_only):
        type_only[source].add(importer)
    return {
        name: Coupling(len(afferent[name]), len(efferent[name]), len(type_only[name]))
        for name in sorted(graph.packages)
    }


def _reachable(start: str, adjacency: Mapping[str, set[str]]) -> set[str]:
    seen: set[str] = set()
    pending = [start]
    while pending:
        current = pending.pop()
        if current not in seen:
            seen.add(current)
            pending.extend(adjacency.get(current, ()))
    return seen


def cycle_edges(graph: Graph, *, include_type_only: bool = False) -> dict[Edge, int]:
    """Returns: por aresta de componente que fecha ciclo, o nº de pares de módulos nela."""
    edges = graph.runtime | graph.type_only if include_type_only else graph.runtime
    counts = Counter(component for _, component in graph.crossing(edges))
    adjacency: dict[str, set[str]] = defaultdict(set)
    for source, target in counts:
        adjacency[source].add(target)
    reach = {name: _reachable(name, adjacency) for name in adjacency}
    return {
        (source, target): count
        for (source, target), count in sorted(counts.items())
        if source in reach.get(target, set())
    }
