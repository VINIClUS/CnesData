"""Abstração por componente: Protocols e ABCs contra classes com comportamento e funções."""

from __future__ import annotations

import ast
import builtins
from collections import defaultdict
from dataclasses import dataclass
from typing import TYPE_CHECKING

from scripts.quality.adapters.framework_facts import Facts, Roots, facts
from scripts.quality.fitness.metrics import Graph
from scripts.quality.fitness.python import module_name

if TYPE_CHECKING:
    from collections.abc import Iterable, Mapping

_ROOTS = Roots(
    route_factories=frozenset(),
    protocol_bases=frozenset({"typing.Protocol", "abc.ABC"}),
    field_class_bases=frozenset(
        {
            "enum.Enum",
            "enum.StrEnum",
            "pandera.DataFrameModel",
            "pydantic.BaseModel",
            "typing.NamedTuple",
            "typing.TypedDict",
        }
    ),
    field_class_decorators=frozenset({"dataclasses.dataclass"}),
)
_FUNCTIONS = (ast.FunctionDef, ast.AsyncFunctionDef)


@dataclass(frozen=True)
class Units:
    """Unidades públicas de topo; tipo de dado sem método público fica fora."""

    abstract: int = 0
    concrete: int = 0

    def __add__(self, other: Units) -> Units:
        return Units(self.abstract + other.abstract, self.concrete + other.concrete)

    @property
    def ratio(self) -> float | None:
        """Returns: abstratas/(abstratas+concretas), ou None sem unidades."""
        total = self.abstract + self.concrete
        return self.abstract / total if total else None


def _base_names(node: ast.ClassDef) -> set[str]:
    return {base.id for base in node.bases if isinstance(base, ast.Name)}


def _errors(trees: Iterable[ast.Module]) -> frozenset[str]:
    classes = [node for tree in trees for node in tree.body if isinstance(node, ast.ClassDef)]
    found = {
        name
        for name, value in vars(builtins).items()
        if isinstance(value, type) and issubclass(value, BaseException)
    }
    size = 0
    while size != len(found):
        size = len(found)
        found |= {node.name for node in classes if _base_names(node) & found}
    return frozenset(found)


def _class_units(node: ast.ClassDef, found: Facts, errors: frozenset[str]) -> Units:
    if node.name in found.protocols:
        return Units(abstract=1)
    behavior = any(isinstance(m, _FUNCTIONS) and not m.name.startswith("_") for m in node.body)
    data = node.name in found.field_classes or node.name in errors
    return Units() if data and not behavior else Units(concrete=1)


def _module_units(tree: ast.Module, found: Facts, errors: frozenset[str]) -> Units:
    total = Units()
    for node in tree.body:
        if isinstance(node, _FUNCTIONS) and not node.name.startswith("_"):
            total += Units(concrete=1)
        elif isinstance(node, ast.ClassDef) and not node.name.startswith("_"):
            total += _class_units(node, found, errors)
    return total


def component_units(sources: Mapping[str, str], packages: frozenset[str]) -> dict[str, Units]:
    """Args: código por caminho relativo à raiz; nomes de pacote do repo.
    Returns: unidades somadas por componente.
    """
    trees = {path: ast.parse(source, filename=path) for path, source in sources.items()}
    found = facts(trees, _ROOTS)
    errors = _errors(trees.values())
    graph = Graph(packages, frozenset())
    totals: dict[str, Units] = defaultdict(Units)
    for path, tree in trees.items():
        totals[graph.component(module_name(path)[0])] += _module_units(tree, found[path], errors)
    return dict(totals)
