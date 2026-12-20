"""Métricas de Martin por componente: acoplamento, instabilidade, abstração, distância e ciclos."""

from __future__ import annotations

import pytest

from scripts.quality.fitness.metrics import (
    Component,
    Coupling,
    Graph,
    Kind,
    Units,
    abstractness,
    cycle_edges,
    depth,
    distance,
    gate_minimum,
    gated,
    instability,
    measure_coupling,
    score,
    zone,
)


def _component(coupling: Coupling, units: Units, kind: Kind = "componente") -> Component:
    return Component("p.c", "src/p/c", coupling, units, kind)


def test_instabilidade_e_ce_sobre_ca_mais_ce() -> None:
    assert instability(Coupling(afferent=3, efferent=1)) == pytest.approx(0.25)


def test_componente_sem_acoplamento_nao_tem_instabilidade() -> None:
    assert instability(Coupling()) is None


def test_abstracao_ignora_dados_no_denominador() -> None:
    assert abstractness(Units(abstract=1, concrete=3, data=40)) == pytest.approx(0.25)


def test_componente_so_de_dados_nao_tem_abstracao_nem_distancia() -> None:
    component = _component(Coupling(afferent=5), Units(data=12))

    assert (abstractness(component.units), distance(component), score(component)) == (
        None,
        None,
        None,
    )


def test_estavel_e_concreto_fica_na_zona_de_dor() -> None:
    component = _component(Coupling(afferent=9, efferent=1), Units(concrete=10))

    assert distance(component) == pytest.approx(0.9)
    assert zone(component) == "dor"


def test_abstrato_e_sem_uso_fica_na_zona_de_inutilidade() -> None:
    component = _component(Coupling(efferent=4), Units(abstract=3, concrete=1))

    assert zone(component) == "inutilidade"


def test_componente_perto_da_sequencia_principal() -> None:
    component = _component(Coupling(afferent=1, efferent=1), Units(abstract=1, concrete=1))

    assert (distance(component), zone(component)) == (0.0, "sequência")


def test_main_e_folha_idiomatica_ficam_fora_de_d() -> None:
    coupling, units = Coupling(afferent=4), Units(concrete=3)

    assert distance(_component(coupling, units, "main")) is None
    assert distance(_component(coupling, units, "folha-idiomatica")) is None


def test_score_e_cem_vezes_um_menos_d() -> None:
    component = _component(Coupling(afferent=3, efferent=1), Units(concrete=4))

    assert score(component) == pytest.approx(25.0)


def test_profundidade_e_statements_por_superficie() -> None:
    assert depth(Units(concrete=2, surface=8, statements=40)) == pytest.approx(5.0)
    assert depth(Units(data=3, statements=9)) is None


def test_minimo_do_gate_impede_que_uma_mudanca_passe_da_tolerancia() -> None:
    assert gate_minimum(5.0) == 19
    assert gate_minimum(10.0) == 9


def test_gate_exige_acoplamento_e_unidades_minimos() -> None:
    big = Units(abstract=4, concrete=15)

    assert gated(_component(Coupling(afferent=10, efferent=9), big), 5.0)
    assert not gated(_component(Coupling(afferent=10, efferent=8), big), 5.0)
    assert not gated(_component(Coupling(afferent=10, efferent=9), Units(concrete=18)), 5.0)
    assert not gated(_component(Coupling(afferent=19), Units(data=30)), 5.0)


_PACKAGES = frozenset({"a", "a.b", "c"})


def test_acoplamento_conta_modulos_como_martin() -> None:
    graph = Graph(
        _PACKAGES,
        frozenset({("a.x", "c.y"), ("a.x", "c.z"), ("a.w", "c.y"), ("c.y", "c.z")}),
    )

    found = measure_coupling(graph)

    assert found["a"] == Coupling(afferent=0, efferent=2)
    assert found["c"] == Coupling(afferent=2, efferent=0)


def test_init_que_reexporta_descendente_nao_e_acoplamento() -> None:
    graph = Graph(_PACKAGES, frozenset({("a", "a.b.m"), ("a.b.m", "a.x")}))

    found = measure_coupling(graph)

    assert found["a"] == Coupling(afferent=1, efferent=0)
    assert cycle_edges(graph) == {}


def test_modulo_comum_do_pacote_pai_que_importa_filho_e_acoplamento() -> None:
    graph = Graph(_PACKAGES, frozenset({("a.app", "a.b.m"), ("a.b.m", "a.deps")}))

    assert cycle_edges(graph) == {("a", "a.b"): 1, ("a.b", "a"): 1}


def test_ciclo_conta_pares_de_modulos_por_aresta_de_componente() -> None:
    edges = {("a.x", "c.y"), ("a.w", "c.z"), ("c.y", "a.x"), ("a.b.m", "c.y")}

    found = cycle_edges(Graph(_PACKAGES, frozenset(edges)))

    assert found == {("a", "c"): 2, ("c", "a"): 1}


def test_import_so_de_type_checking_conta_a_parte_e_nao_fecha_ciclo() -> None:
    graph = Graph(_PACKAGES, frozenset({("a.x", "c.y")}), frozenset({("c.y", "a.x")}))

    assert cycle_edges(graph) == {}
    assert measure_coupling(graph)["c"] == Coupling(afferent=1, efferent=0, type_only=1)
    assert cycle_edges(graph, include_type_only=True) == {("a", "c"): 1, ("c", "a"): 1}


def test_ce_so_de_type_checking_conta_modulos_distintos_como_ce() -> None:
    type_only = frozenset({("c.y", "a.x"), ("c.y", "a.w"), ("c.z", "a.x")})
    graph = Graph(_PACKAGES, frozenset(), type_only)

    assert measure_coupling(graph)["c"] == Coupling(type_only=2)
