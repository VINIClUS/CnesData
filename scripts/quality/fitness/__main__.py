"""CLI de fitness: chaves de ciclo, scores de sequência principal e relatório completo."""

from __future__ import annotations

import argparse
import sys
from dataclasses import dataclass
from pathlib import Path, PurePath
from typing import TYPE_CHECKING

from scripts.quality.fitness.golang import file_complexity, measure_packages
from scripts.quality.fitness.hotspots import churn, hotspots
from scripts.quality.fitness.metrics import Component, Graph, cycle_edges, gated, score
from scripts.quality.fitness.python import (
    ModuleFacts,
    components,
    declared_namespaces,
    load_graph,
    measure_modules,
    missing_packages,
    mixins,
    module_name,
    with_packages,
)
from scripts.quality.fitness.report import Snapshot, render

if TYPE_CHECKING:
    from collections.abc import Sequence

    from scripts.quality.fitness.golang import Run

DEFAULT_TOLERANCE = 5.0
_EXIT_CONFIG = 2
_HOTSPOTS = 20
_SRC = "src"
_INIT = "__init__"
NAMESPACES = Path("quality/fitness-namespaces.txt")


@dataclass(frozen=True)
class _Python:
    sources: dict[str, str]
    modules: dict[str, ModuleFacts]
    graph: Graph
    components: list[Component]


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


def _python(paths: Sequence[str]) -> _Python:
    namespaces = _namespaces(paths)
    sources = {path: Path(path).read_text(encoding="utf-8") for path in paths}
    modules = measure_modules(sources)
    roots, packages = with_packages(modules, namespaces)
    _import_roots(paths)
    graph = load_graph(roots, packages)
    return _Python(sources, modules, graph, components(modules, graph, namespaces))


def cycle_keys(found: _Python) -> list[str]:
    """Returns: uma chave `componente::component-cycle::importado` por aresta de componente
    dentro de um ciclo; a contagem por par de módulos fica no relatório.
    """
    path_of = {component.name: component.path for component in found.components}
    return [
        f"{path_of[source]}::component-cycle::{target}"
        for source, target in cycle_edges(found.graph)
    ]


def score_lines(found: _Python, tolerance: float) -> list[str]:
    """Returns: `componente::main-sequence::nome <100*(1-D)>` dos componentes com massa."""
    return [
        f"{c.path}::main-sequence::{c.name} {score(c)}"
        for c in found.components
        if gated(c, tolerance)
    ]


def _report(found: _Python, args: argparse.Namespace) -> str:
    runs: list[Run] = [
        (Path(listing).read_text("utf-8"), Path(facts).read_text("utf-8"))
        for listing, facts in args.go
    ]
    root = Path.cwd().resolve()
    changes = churn(Path(args.churn).read_text(encoding="utf-8"))
    complexity = {path: m.complexity for path, m in found.modules.items()}
    complexity.update(file_complexity(runs, root))
    only_type = cycle_edges(found.graph, include_type_only=True)
    snapshot = Snapshot(
        python=found.components,
        go=measure_packages(runs, root),
        cycles=cycle_edges(found.graph),
        type_cycles={e: n for e, n in only_type.items() if e not in cycle_edges(found.graph)},
        modules=list(found.modules.values()),
        mixins=mixins(found.sources),
        hotspots=hotspots(changes, complexity, _HOTSPOTS),
        churn=changes,
        tolerance=args.tolerance,
    )
    return render(snapshot)


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Fitness functions de arquitetura.")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("cycles", help="chaves de ratchet de ciclos entre componentes")
    sequence = commands.add_parser("main-sequence", help="scores 100*(1-D) por componente")
    sequence.add_argument("--tolerance", type=float, default=DEFAULT_TOLERANCE)
    report = commands.add_parser("report", help="relatório completo em Markdown")
    report.add_argument("--tolerance", type=float, default=DEFAULT_TOLERANCE)
    report.add_argument("--churn", required=True, help="saída de git log --name-only")
    report.add_argument("--go", nargs=2, action="append", default=[], metavar=("LIST", "FACTS"))
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    """Args: subcomando e opções; caminhos `.py` separados por NUL no stdin.
    Returns: 0 com o resultado no stdout; 2 com diretório de `src` sem `__init__.py` fora de
    `quality/fitness-namespaces.txt`, ou com entrada dessa lista sem motivo ou obsoleta.
    """
    args = _parser().parse_args(sys.argv[1:] if argv is None else argv)
    try:
        found = _python(_paths(sys.stdin.read()))
    except NamespacePackageError as error:
        sys.stderr.write("".join(f"{problem}\n" for problem in error.args[0]))
        return _EXIT_CONFIG
    if args.command == "cycles":
        lines = cycle_keys(found)
    elif args.command == "main-sequence":
        lines = score_lines(found, args.tolerance)
    else:
        lines = [_report(found, args).rstrip("\n")]
    sys.stdout.write("".join(f"{line}\n" for line in lines))
    return 0


if __name__ == "__main__":
    sys.exit(main())
