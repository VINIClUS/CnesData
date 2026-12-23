"""Tabela Markdown de acoplamento: Ca, Ce e I por componente Python."""

from __future__ import annotations

import subprocess
import sys
from collections import defaultdict
from dataclasses import dataclass
from typing import TYPE_CHECKING

from scripts.quality.fitness.__main__ import NamespacePackageError, repo_graph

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

| Componente | Ca | Ce | I |
|---|---:|---:|---:|
"""


@dataclass(frozen=True)
class Coupling:
    """Ca: módulos de fora que importam o componente; Ce: módulos dele que importam fora."""

    ca: int
    ce: int

    @property
    def instability(self) -> str:
        """Returns: Ce/(Ca+Ce) com duas casas, ou `-` sem acoplamento."""
        total = self.ca + self.ce
        return f"{self.ce / total:.2f}" if total else "-"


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
        graph, _ = repo_graph(_git("ls-files").splitlines())
    except NamespacePackageError as error:
        sys.stderr.writelines(f"{problem}\n" for problem in error.args[0])
        return _EXIT_CONFIG
    sys.stdout.write(_HEADER.format(commit=commit, date=date))
    sys.stdout.writelines(
        f"| `{name}` | {row.ca} | {row.ce} | {row.instability} |\n"
        for name, row in coupling_rows(graph)
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
