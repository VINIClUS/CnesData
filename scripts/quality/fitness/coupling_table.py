"""Tabela Markdown de acoplamento: Ca, Ce, I, A e D por componente Python."""

from __future__ import annotations

import subprocess
import sys
from collections import defaultdict
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING

from scripts.quality.fitness.__main__ import NamespacePackageError, repo_graph
from scripts.quality.fitness.abstractness import Units, component_units

if TYPE_CHECKING:
    from scripts.quality.fitness.metrics import Graph

_EXIT_CONFIG = 2
_SOURCES = (":(glob)packages/*/src/**/*.py", ":(glob)apps/*/src/**/*.py")
_HEADER = """\
# Tabela de acoplamento

Arquivo gerado: não edite à mão. Ele lista quantos módulos dependem de cada componente Python e
de quantos módulos próprios partem dependências. Leia junto com
[a interpretação](coupling.md), que explica as colunas.

- Commit de origem (o último que mudou o código medido): `{commit}`
- Data do commit: {date}
- Para regenerar, com o código já commitado:

```bash
uv run python -m scripts.quality.fitness.coupling_table > docs/architecture/coupling-table.md
```

| Componente | Ca | Ce | I | A | D |
|---|---:|---:|---:|---:|---:|
"""


@dataclass(frozen=True)
class Coupling:
    """Ca: módulos de fora que importam o componente; Ce: módulos dele que importam fora."""

    ca: int
    ce: int

    @property
    def instability(self) -> float | None:
        """Returns: Ce/(Ca+Ce), ou None sem acoplamento."""
        total = self.ca + self.ce
        return self.ce / total if total else None


def distance(coupling: Coupling, units: Units) -> float | None:
    """Returns: |A + I - 1|, ou None se A ou I é indefinido."""
    if coupling.instability is None or units.ratio is None:
        return None
    return abs(units.ratio + coupling.instability - 1)


def _cell(value: float | None) -> str:
    return "-" if value is None else f"{value:.2f}"


def table_row(name: str, coupling: Coupling, units: Units) -> str:
    """Returns: linha Markdown do componente, com `-` no que é indefinido."""
    ratios = (coupling.instability, units.ratio, distance(coupling, units))
    cells = (f"`{name}`", str(coupling.ca), str(coupling.ce), *map(_cell, ratios))
    return f"| {' | '.join(cells)} |\n"


def coupling_rows(graph: Graph) -> list[tuple[str, Coupling]]:
    """Returns: um par (componente, acoplamento) por componente, em ordem alfabética."""
    afferent: dict[str, set[str]] = defaultdict(set)
    efferent: dict[str, set[str]] = defaultdict(set)
    for importer, source, target in graph.crossing_modules():
        afferent[target].add(importer)
        efferent[source].add(importer)
    return [
        (name, Coupling(len(afferent[name]), len(efferent[name])))
        for name in sorted(graph.packages)
    ]


def _git(*args: str) -> str:
    command = ["git", "-c", "core.quotePath=false", *args, "--", *_SOURCES]
    return subprocess.run(command, capture_output=True, text=True, check=True).stdout


def main() -> int:
    """Returns: 0 com a tabela no stdout; 2 com código não commitado ou namespace inválido."""
    dirty = _git("status", "--porcelain", "--untracked-files=all").splitlines()
    if dirty:
        sys.stderr.writelines(f"coupling_uncommitted_source path={line[3:]}\n" for line in dirty)
        return _EXIT_CONFIG
    commit, date = _git("log", "-1", "--format=%H %cs").split()
    try:
        paths = _git("ls-files").splitlines()
        graph, _ = repo_graph(paths)
    except NamespacePackageError as error:
        sys.stderr.writelines(f"{problem}\n" for problem in error.args[0])
        return _EXIT_CONFIG
    sys.stdout.write(_HEADER.format(commit=commit, date=date))
    sources = {path: Path(path).read_text(encoding="utf-8") for path in paths}
    units = component_units(sources, graph.packages)
    sys.stdout.writelines(
        table_row(name, row, units.get(name, Units())) for name, row in coupling_rows(graph)
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
