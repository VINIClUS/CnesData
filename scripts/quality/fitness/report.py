"""Relatório completo de fitness em Markdown: ranking, ciclos, profundidade, mixins e alvos."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import PurePath
from typing import TYPE_CHECKING

from scripts.quality.fitness.metrics import (
    Component,
    abstractness,
    depth,
    distance,
    gated,
    instability,
    zone,
)

if TYPE_CHECKING:
    from collections.abc import Iterable, Mapping, Sequence

    from scripts.quality.fitness.hotspots import Hotspot
    from scripts.quality.fitness.metrics import Edge
    from scripts.quality.fitness.python import Mixin, ModuleFacts

_RANKED = 10
_MODULE_SURFACE = 20
_INFRA = "packages/cnes_infra/src/cnes_infra"
_DOMAIN = "packages/cnes_domain/src/cnes_domain"


@dataclass(frozen=True)
class Target:
    label: str
    component: str
    files: tuple[str, ...]


_TARGETS = (
    Target(
        "D-1 (#758)",
        "cnes_infra.control_plane",
        (
            f"{_INFRA}/control_plane/dynamodb_claims.py",
            f"{_INFRA}/control_plane/dynamodb_adapter.py",
        ),
    ),
    Target(
        "D-2 (#759)",
        "cnes_domain.orchestration",
        (
            f"{_DOMAIN}/orchestration/dispatch_admission.py",
            f"{_DOMAIN}/control_plane/environment_gate.py",
            f"{_INFRA}/control_plane/dynamodb_environment_gate.py",
        ),
    ),
    Target(
        "D-3 (#760)",
        "cnes_infra.billing",
        (
            f"{_INFRA}/billing/_dynamodb_quota_items.py",
            *(
                f"{_INFRA}/billing/dynamodb_quota{suffix}.py"
                for suffix in (
                    "_ledger",
                    "",
                    "_capacity",
                    "_settlement",
                    "_recovery",
                    "_actions",
                    "_counters",
                    "_unmetered",
                )
            ),
        ),
    ),
)


@dataclass(frozen=True)
class Snapshot:
    python: list[Component]
    go: list[Component]
    cycles: Mapping[Edge, int]
    type_cycles: Mapping[Edge, int]
    modules: list[ModuleFacts]
    mixins: list[Mixin]
    hotspots: list[Hotspot]
    churn: Mapping[str, int]
    tolerance: float


def _num(value: float | None) -> str:
    return "-" if value is None else f"{value:.2f}"


def _by_distance(components: Iterable[Component]) -> list[Component]:
    return sorted(components, key=lambda c: (-(distance(c) or -1.0), c.name))


def _component_churn(component: Component, churn: Mapping[str, int]) -> int:
    return sum(
        count for path, count in churn.items() if PurePath(path).parent.as_posix() == component.path
    )


def _python_rows(snapshot: Snapshot) -> Iterable[str]:
    yield "| Componente | Ca | Ce | Ce só TYPE_CHECKING | I | A | D | zona | gate | churn |"
    yield "|---|---|---|---|---|---|---|---|---|---|"
    for c in _by_distance(snapshot.python):
        cells = (
            c.name,
            str(c.coupling.afferent),
            str(c.coupling.efferent),
            str(c.coupling.type_only),
            _num(instability(c.coupling)),
            _num(abstractness(c.units)),
            _num(distance(c)),
            zone(c),
            "sim" if gated(c, snapshot.tolerance) else "não",
            str(_component_churn(c, snapshot.churn)),
        )
        yield f"| {' | '.join(cells)} |"


def _cycle_lines(cycles: Mapping[Edge, int]) -> Iterable[str]:
    if not cycles:
        yield "- nenhum"
    for (source, target), count in sorted(cycles.items()):
        yield f"- {source} -> {target}: {count} imports"


def _cycle_section(snapshot: Snapshot) -> Iterable[str]:
    yield "## Python: ciclos entre componentes"
    yield ""
    yield "Arestas de runtime dentro de um ciclo (gate `fitness-cycles`, uma chave por aresta):"
    yield ""
    yield from _cycle_lines(snapshot.cycles)
    yield ""
    pairs, edges = sum(snapshot.cycles.values()), len(snapshot.cycles)
    yield f"Dívida: {pairs} pares de módulos em {edges} arestas de ciclo."
    yield ""
    yield "Arestas que só fecham ciclo somando os imports de TYPE_CHECKING (só relatório):"
    yield ""
    yield from _cycle_lines(snapshot.type_cycles)


def _depth_section(snapshot: Snapshot) -> Iterable[str]:
    yield "## Profundidade"
    yield ""
    yield "Statements de implementação por ponto de superfície pública; menor é mais raso."
    yield ""
    yield "| Componente | profundidade | superfície | statements |"
    yield "|---|---|---|---|"
    ranked = [c for c in snapshot.python if depth(c.units) is not None]
    for c in sorted(ranked, key=lambda c: (depth(c.units) or 0.0, c.name))[:_RANKED]:
        yield f"| {c.name} | {_num(depth(c.units))} | {c.units.surface} | {c.units.statements} |"
    yield ""
    yield f"Módulos com superfície >= {_MODULE_SURFACE}, do mais raso:"
    yield ""
    yield "| Módulo | profundidade | superfície | statements |"
    yield "|---|---|---|---|"
    wide = [m for m in snapshot.modules if m.units.surface >= _MODULE_SURFACE]
    for m in sorted(wide, key=lambda m: (depth(m.units) or 0.0, m.path))[:_RANKED]:
        yield f"| {m.path} | {_num(depth(m.units))} | {m.units.surface} | {m.units.statements} |"


def _mixin_section(mixins: Sequence[Mixin]) -> Iterable[str]:
    yield "## Mixins"
    yield ""
    yield "| Classe | mixins | arquivo | bases |"
    yield "|---|---|---|---|"
    for mixin in mixins:
        yield f"| {mixin.qualname} | {len(mixin.bases)} | {mixin.path} | {', '.join(mixin.bases)} |"


def _go_section(components: Sequence[Component]) -> Iterable[str]:
    yield "## Go: pacotes por D"
    yield ""
    yield "| Pacote | tipo | Ca | Ce | I | A | D | zona | profundidade |"
    yield "|---|---|---|---|---|---|---|---|---|"
    for c in _by_distance(components):
        cells = (
            c.name,
            c.kind,
            str(c.coupling.afferent),
            str(c.coupling.efferent),
            _num(instability(c.coupling)),
            _num(abstractness(c.units)),
            _num(distance(c)),
            zone(c),
            _num(depth(c.units)),
        )
        yield f"| {' | '.join(cells)} |"


def _hotspot_section(spots: Sequence[Hotspot]) -> Iterable[str]:
    yield "## Hotspots"
    yield ""
    yield "| Arquivo | churn | complexidade | churn x complexidade |"
    yield "|---|---|---|---|"
    for spot in spots:
        yield f"| {spot.path} | {spot.churn} | {spot.complexity} | {spot.score} |"


def _target_lines(target: Target, snapshot: Snapshot) -> Iterable[str]:
    yield f"### {target.label}"
    yield ""
    for c in (c for c in snapshot.python if c.name == target.component):
        gate = "sim" if gated(c, snapshot.tolerance) else "não"
        yield f"- {c.name}: D={_num(distance(c))}, zona {zone(c)}, gate {gate}"
    for m in (m for m in snapshot.modules if m.path in target.files):
        yield (
            f"- {m.path}: profundidade {_num(depth(m.units))}, superfície {m.units.surface}, "
            f"statements {m.units.statements}"
        )
    for mixin in (m for m in snapshot.mixins if m.path in target.files):
        yield f"- {mixin.qualname}: {len(mixin.bases)} mixins"
    for (source, other), count in sorted(snapshot.cycles.items()):
        if target.component in (source, other):
            yield f"- ciclo {source} -> {other}: {count} imports"
    yield ""


def render(snapshot: Snapshot) -> str:
    """Returns: o relatório completo em Markdown."""
    lines = [
        "# Fitness de arquitetura",
        "",
        "Gerado por `scripts/quality/nightly.d/60-fitness-report.sh`. Definições e calibração em",
        "`docs/quality.md`, seção Fitness de arquitetura.",
        "",
        "## Python: componentes por D",
        "",
        *_python_rows(snapshot),
        "",
        *_cycle_section(snapshot),
        "",
        *_depth_section(snapshot),
        "",
        *_mixin_section(snapshot.mixins),
        "",
        *_go_section(snapshot.go),
        "",
        *_hotspot_section(snapshot.hotspots),
        "",
        "## Alvos D-1, D-2 e D-3",
        "",
    ]
    for target in _TARGETS:
        lines.extend(_target_lines(target, snapshot))
    return "\n".join(lines).rstrip() + "\n"
