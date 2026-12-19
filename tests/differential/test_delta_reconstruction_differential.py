"""Diferencial: reconstruct_from_deltas contra uma referência ingênua em dict."""

from __future__ import annotations

from collections import Counter

import polars as pl
from hypothesis import given
from hypothesis import strategies as st

from data_processor.pipeline.delta_reconstruction import reconstruct_from_deltas

type Row = dict[str, str | int | None]
type Key = tuple[str, ...]

_NATURAL_KEY = ("K1", "K2")
_SCHEMA = {"K1": pl.String, "K2": pl.String, "V": pl.Int64}
_DELTA_SCHEMA = {**_SCHEMA, "_op": pl.String}

_componente = st.sampled_from([None, "", "a", "ab", "b"])
_valor = st.one_of(st.none(), st.integers(min_value=-5, max_value=5))


def _chave(row: Row) -> Key:
    return tuple("" if row[column] is None else str(row[column]) for column in _NATURAL_KEY)


_linhas_base = st.lists(
    st.fixed_dictionaries({"K1": _componente, "K2": _componente, "V": _valor}),
    max_size=6,
    unique_by=_chave,
)


@st.composite
def _linha_delta(draw: st.DrawFn) -> Row:
    operacao = draw(st.sampled_from(["I", "U", "D"]))
    valor = None if operacao == "D" else draw(_valor)
    return {"K1": draw(_componente), "K2": draw(_componente), "V": valor, "_op": operacao}


_deltas = st.lists(st.lists(_linha_delta(), max_size=8), max_size=3)


def _referencia(base: list[Row], deltas: list[list[Row]]) -> Counter[tuple[object, ...]]:
    estado = {_chave(row): row for row in base}
    for delta in deltas:
        apagadas = {_chave(row) for row in delta if row["_op"] == "D"}
        ultimas = {_chave(row): row for row in delta if row["_op"] != "D"}
        for chave in {_chave(row) for row in delta}:
            estado.pop(chave, None)
        estado |= {chave: row for chave, row in ultimas.items() if chave not in apagadas}
    return Counter((row["K1"], row["K2"], row["V"]) for row in estado.values())


@given(base=_linhas_base, deltas=_deltas)
def test_reconstrucao_coincide_com_a_referencia_em_dict(
    base: list[Row], deltas: list[list[Row]]
) -> None:
    frames = [pl.DataFrame(delta, schema=_DELTA_SCHEMA) for delta in deltas]

    result = reconstruct_from_deltas(pl.DataFrame(base, schema=_SCHEMA), frames, _NATURAL_KEY)

    assert result.columns == list(_SCHEMA)
    assert Counter(result.rows()) == _referencia(base, deltas)
