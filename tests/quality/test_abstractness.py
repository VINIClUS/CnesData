"""Abstração (A) por componente: Protocols contra código concreto, sem contar tipos de dado."""

from __future__ import annotations

import pytest

from scripts.quality.fitness.abstractness import Units, component_units

_MOD = "packages/x/src/x/mod.py"
_PACKAGES = frozenset({"x", "x.sub"})


def _units(source: str, **others: str) -> Units:
    return component_units({_MOD: source, **others}, _PACKAGES)["x"]


@pytest.mark.parametrize(
    "source",
    [
        "from typing import Protocol\nclass Porta(Protocol):\n    def ler(self) -> int: ...\n",
        "from abc import ABC\nclass Base(ABC):\n    pass\n",
    ],
    ids=["protocol", "abc"],
)
def test_protocol_e_abc_sao_abstratos(source: str) -> None:
    assert _units(source) == Units(abstract=1)


@pytest.mark.parametrize(
    "source",
    [
        "from pydantic import BaseModel\nclass M(BaseModel):\n    a: int\n",
        "from dataclasses import dataclass\n@dataclass\nclass D:\n    a: int\n",
        "from enum import StrEnum\nclass E(StrEnum):\n    A = 'a'\n",
        "class FalhaError(Exception):\n    pass\n",
        "class Falha(ValueError):\n    pass\nclass Filha(Falha):\n    pass\n",
    ],
    ids=["pydantic", "dataclass", "strenum", "excecao", "excecao-herdada"],
)
def test_tipo_de_dado_sem_metodo_publico_fica_fora_de_a(source: str) -> None:
    assert _units(source) == Units()


def test_dado_herdado_de_base_de_outro_modulo_continua_dado() -> None:
    base = "from pydantic import BaseModel\nclass Base(BaseModel):\n    a: int\n"
    filho = "from x.base import Base\nclass Filho(Base):\n    b: int\n"

    assert _units(filho, **{"packages/x/src/x/base.py": base}) == Units()


def test_dataclass_com_metodo_publico_e_concreta() -> None:
    source = (
        "from dataclasses import dataclass\n@dataclass\nclass Conta:\n    saldo: int\n"
        "    def debitar(self) -> int:\n        return 0\n"
    )

    assert _units(source) == Units(concrete=1)


def test_funcao_publica_e_concreta_e_nome_privado_nao_conta() -> None:
    source = "def f(): ...\nasync def g(): ...\ndef _h(): ...\nclass _P:\n    def m(self): ...\n"

    assert _units(source) == Units(concrete=2)


def test_soma_modulos_do_pacote_e_separa_subpacote() -> None:
    sources = {
        _MOD: "def f(): ...\n",
        "packages/x/src/x/__init__.py": "def g(): ...\n",
        "packages/x/src/x/sub/n.py": "def h(): ...\n",
    }

    assert component_units(sources, _PACKAGES) == {
        "x": Units(concrete=2),
        "x.sub": Units(concrete=1),
    }


def test_a_e_indefinida_sem_unidades() -> None:
    assert Units().ratio is None
    assert Units(abstract=1, concrete=3).ratio == pytest.approx(0.25)
