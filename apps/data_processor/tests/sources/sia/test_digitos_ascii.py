"""Regressão: transformações SIA reconhecem só dígitos ASCII (#776)."""

from __future__ import annotations

from typing import TYPE_CHECKING

import pytest

from data_processor.sources.sia.sia_adapter import canonicalize_apa
from data_processor.sources.sia.sia_dim_sync import (
    build_reference_municipio,
    build_reference_sigtap,
)

if TYPE_CHECKING:
    from .conftest import SiaHarness

_ARABIC_INDIC = str.maketrans("0123456789", "".join(map(chr, range(0x0660, 0x066A))))


def _linha(sia: SiaHarness, subtype: str, **alterado: str) -> dict[str, object]:
    return {**sia.load_fixture("raw_rows.json")[subtype][0], **alterado}


def test_sigtap_anula_codigo_e_competencia_com_digito_nao_ascii(sia: SiaHarness) -> None:
    row = _linha(
        sia,
        "DIM_SIGTAP",
        co_procedimento="0301010072".translate(_ARABIC_INDIC),
        dt_competencia="202601".translate(_ARABIC_INDIC),
    )

    data = build_reference_sigtap(sia.raw_frame("DIM_SIGTAP", [row]))

    assert data.select("cod_procedimento", "competencia_sigtap").rows() == [(None, None)]


@pytest.mark.parametrize(
    ("coduf", "codmunic"),
    [
        ("35", "354130".translate(_ARABIC_INDIC)),
        ("35", "3541307".translate(_ARABIC_INDIC)),
        ("35".translate(_ARABIC_INDIC), "4130"),
        ("35", "4130".translate(_ARABIC_INDIC)),
    ],
)
def test_municipio_anula_codigo_com_digito_nao_ascii(
    sia: SiaHarness, coduf: str, codmunic: str
) -> None:
    row = _linha(sia, "DIM_MUNICIPIO", coduf=coduf, codmunic=codmunic)

    data = build_reference_municipio(sia.raw_frame("DIM_MUNICIPIO", [row]))

    assert data.select("ibge6", "ibge7").rows() == [(None, None)]


def test_producao_nao_reformata_competencia_com_digito_nao_ascii(sia: SiaHarness) -> None:
    competencia = "202601".translate(_ARABIC_INDIC)
    row = _linha(sia, "SIA_APA", prd_cmp=competencia)

    data = canonicalize_apa(sia.raw_frame("SIA_APA", [row]))

    assert data.get_column("competencia").to_list() == [competencia]
