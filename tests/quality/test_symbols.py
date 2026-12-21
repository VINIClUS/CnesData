"""Escopo por linha usado pelas chaves de ast-grep e vulture."""

from __future__ import annotations

import pytest

from scripts.quality.symbols import symbol_at

_SYMBOLS = """\
import os


@decorador
class Classe:
    atributo = 1

    def metodo(self):
        def interna():
            return 1
        return interna
"""


@pytest.mark.parametrize(
    ("line", "symbol"),
    [
        (1, "<module>"),
        (4, "<module>"),
        (6, "Classe"),
        (8, "Classe.metodo"),
        (9, "Classe.metodo.interna"),
        (11, "Classe.metodo"),
    ],
)
def test_simbolo_e_o_escopo_mais_interno_que_contem_a_linha(line: int, symbol: str) -> None:
    assert symbol_at(_SYMBOLS, line) == symbol
