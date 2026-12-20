"""Hotspots (churn x complexidade) e relatório completo com ranking e alvos D-1, D-2, D-3."""

from __future__ import annotations

from scripts.quality.fitness.hotspots import Hotspot, churn, hotspots
from scripts.quality.fitness.metrics import Component, Coupling, Units
from scripts.quality.fitness.python import Mixin, ModuleFacts
from scripts.quality.fitness.report import Snapshot, render

_CLAIMS = "packages/cnes_infra/src/cnes_infra/control_plane/dynamodb_claims.py"
_PLANE = "packages/cnes_infra/src/cnes_infra/control_plane"


def test_churn_conta_commits_por_arquivo_no_log() -> None:
    log = "a.py\nb.go\n\na.py\n\nc.md\n"

    assert churn(log) == {"a.py": 2, "b.go": 1, "c.md": 1}


def test_hotspots_ordena_por_churn_vezes_complexidade_e_ignora_sem_complexidade() -> None:
    found = hotspots({"a.py": 2, "b.go": 5, "c.md": 9}, {"a.py": 30, "b.go": 4}, limit=5)

    assert found == [Hotspot("a.py", 2, 30), Hotspot("b.go", 5, 4)]
    assert found[0].score == 60


def _snapshot() -> Snapshot:
    plane = Component(
        "cnes_infra.control_plane",
        _PLANE,
        Coupling(afferent=30, efferent=20, type_only=30),
        Units(concrete=74, data=7, surface=402, statements=1773),
    )
    leaf = Component(
        "internal/obs", "apps/x/internal/obs", Coupling(5), Units(concrete=3), "folha-idiomatica"
    )
    return Snapshot(
        python=[plane],
        go=[leaf],
        cycles={("cnes_infra.control_plane", "cnes_infra.billing"): 20},
        type_cycles={("cnes_domain.billing", "cnes_domain"): 13},
        modules=[
            ModuleFacts(
                _CLAIMS,
                "cnes_infra.control_plane.dynamodb_claims",
                False,
                Units(concrete=1, surface=20, statements=300),
                80,
            )
        ],
        mixins=[Mixin(f"{_PLANE}/dynamodb_adapter.py", "DynamoDBControlPlane", ("A", "B", "C"))],
        hotspots=[Hotspot(_CLAIMS, 7, 80)],
        churn={_CLAIMS: 7},
        tolerance=5.0,
    )


def test_relatorio_traz_ranking_ciclos_mixins_go_hotspots_e_alvos() -> None:
    report = render(_snapshot())

    for heading in (
        "## Python: componentes por D",
        "## Python: ciclos entre componentes",
        "## Profundidade",
        "## Mixins",
        "## Go: pacotes por D",
        "## Hotspots",
        "## Alvos D-1, D-2 e D-3",
    ):
        assert heading in report
    assert (
        "| cnes_infra.control_plane | 30 | 20 | 30 | 0.40 | 0.00 | 0.60 | dor | sim | 7 |" in report
    )
    assert "- cnes_infra.control_plane -> cnes_infra.billing: 20 imports" in report
    assert "Dívida: 20 pares de módulos em 1 arestas de ciclo." in report
    assert "- cnes_domain.billing -> cnes_domain: 13 imports" in report
    assert "| DynamoDBControlPlane | 3 |" in report
    assert "| internal/obs | folha-idiomatica |" in report
    assert f"| {_CLAIMS} | 7 | 80 | 560 |" in report


def test_alvo_d1_liga_componente_modulo_e_mixin() -> None:
    report = render(_snapshot())
    section = report.split("## Alvos D-1, D-2 e D-3", 1)[1]

    assert "D-1 (#758)" in section
    assert "cnes_infra.control_plane: D=0.60, zona dor, gate sim" in section
    assert f"{_CLAIMS}: profundidade 15.00, superfície 20, statements 300" in section
    assert "DynamoDBControlPlane: 3 mixins" in section
    assert "D-3 (#760)" in section
