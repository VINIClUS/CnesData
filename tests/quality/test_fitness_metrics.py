"""Arestas de componente que fecham ciclo."""

from __future__ import annotations

from scripts.quality.fitness.metrics import Graph, cycle_edges

_PACKAGES = frozenset({"a", "a.b", "c"})


def test_init_que_reexporta_descendente_nao_e_acoplamento() -> None:
    graph = Graph(_PACKAGES, frozenset({("a", "a.b.m"), ("a.b.m", "a.x")}))

    assert cycle_edges(graph) == []


def test_modulo_comum_do_pacote_pai_que_importa_filho_e_acoplamento() -> None:
    graph = Graph(_PACKAGES, frozenset({("a.app", "a.b.m"), ("a.b.m", "a.deps")}))

    assert cycle_edges(graph) == [("a", "a.b"), ("a.b", "a")]


def test_ciclo_tem_uma_aresta_por_par_de_componentes() -> None:
    edges = {("a.x", "c.y"), ("a.w", "c.z"), ("c.y", "a.x"), ("a.b.m", "c.y")}

    found = cycle_edges(Graph(_PACKAGES, frozenset(edges)))

    assert found == [("a", "c"), ("c", "a")]
