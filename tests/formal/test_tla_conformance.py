"""Conformidade entre as tabelas de transição do código e as constantes da spec TLA+."""

import re
import sys
from pathlib import Path

import pytest

from cnes_domain.control_plane import transitions

SPEC = Path(__file__).resolve().parents[2] / "formal/control_plane/RunLifecycle.tla"


def _sem_comentarios(texto: str) -> str:
    achados = 1
    while achados:
        texto, achados = re.subn(r"\(\*(?:(?!\(\*|\*\)).)*\*\)", "", texto, flags=re.DOTALL)
    return re.sub(r"\\\*.*", "", texto)


def _constante(nome: str) -> str:
    texto = _sem_comentarios(SPEC.read_text(encoding="utf-8"))
    achado = re.search(rf"^{nome} ==\s*\{{(.*?)\}}", texto, re.MULTILINE | re.DOTALL)
    assert achado is not None, f"constante={nome} ausente"
    return achado.group(1)


def _arestas(nome: str) -> set[tuple[str, str]]:
    return set(re.findall(r'<<\s*"(\w+)"\s*,\s*"(\w+)"\s*>>', _constante(nome)))


@pytest.mark.parametrize(
    ("constante", "tabela"),
    [
        ("JobTransitions", "_JOB_TRANSITIONS"),
        ("RunTransitions", "_RUN_TRANSITIONS"),
        ("UnitTransitions", "_UNIT_TRANSITIONS"),
    ],
)
def test_tabela_de_transicoes_do_codigo_e_igual_a_da_spec(constante: str, tabela: str) -> None:
    codigo = {
        (origem.name, destino.name)
        for origem, destinos in getattr(transitions, tabela).items()
        for destino in destinos
    }

    assert _arestas(constante) == codigo


def test_estados_cancelaveis_de_unidade_sao_iguais_aos_da_spec() -> None:
    codigo = {estado.name for estado in transitions._UNIT_NONTERMINAL}

    assert set(re.findall(r'"(\w+)"', _constante("UnitCancelFrom"))) == codigo


@pytest.mark.parametrize(
    "comentada",
    [
        '\\* <<"PENDING", "LEASED">>,',
        '(* <<"PENDING", "LEASED">>, *)',
        '(* a (* b *) <<"PENDING", "LEASED">>, *)',
    ],
)
def test_aresta_comentada_na_spec_nao_conta(
    comentada: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    spec = tmp_path / "Spec.tla"
    spec.write_text(
        f'JobTransitions == {{\n    {comentada}\n    <<"LEASED", "SUCCEEDED">> }}\n',
        encoding="utf-8",
    )
    monkeypatch.setattr(sys.modules[__name__], "SPEC", spec)

    assert _arestas("JobTransitions") == {("LEASED", "SUCCEEDED")}
