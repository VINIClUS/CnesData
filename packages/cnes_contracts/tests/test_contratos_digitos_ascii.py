"""Regressão: contratos aceitam só dígitos ASCII (#776)."""

import pytest
from pydantic import BaseModel, ValidationError

from cnes_contracts.dims import (
    CBO,
    CID10,
    Estabelecimento,
    Municipio,
    ProcedimentoSUS,
    Profissional,
)
from cnes_contracts.fatos import Internacao

_ARABIC_INDIC = str.maketrans("0123456789", "".join(map(chr, range(0x0660, 0x066A))))
_CAMPOS: list[tuple[type[BaseModel], str, str]] = [
    (Profissional, "cns", "700000000000001"),
    (Estabelecimento, "cnes", "2795001"),
    (Estabelecimento, "cnpj_mantenedora", "55293427000117"),
    (ProcedimentoSUS, "cod_sigtap", "0301010072"),
    (CBO, "cod_cbo", "225125"),
    (CID10, "cod_cid", "J189"),
    (Municipio, "ibge6", "354130"),
    (Municipio, "ibge7", "3541307"),
    (Internacao, "num_aih", "3525100000001"),
]


def _campos_recusados(modelo: type[BaseModel], campo: str, valor: str) -> set[str]:
    with pytest.raises(ValidationError) as erro:
        modelo.model_validate({campo: valor})
    return {
        str(item["loc"][0])
        for item in erro.value.errors()
        if item["type"] == "string_pattern_mismatch"
    }


@pytest.mark.parametrize(("modelo", "campo", "valor"), _CAMPOS)
def test_rejeita_contrato_com_digito_nao_ascii(
    modelo: type[BaseModel], campo: str, valor: str
) -> None:
    assert campo in _campos_recusados(modelo, campo, valor.translate(_ARABIC_INDIC))


@pytest.mark.parametrize(("modelo", "campo", "valor"), _CAMPOS)
def test_rejeita_contrato_com_quebra_de_linha_final(
    modelo: type[BaseModel], campo: str, valor: str
) -> None:
    assert campo in _campos_recusados(modelo, campo, f"{valor}\n")


@pytest.mark.parametrize(("modelo", "campo", "valor"), _CAMPOS)
def test_aceita_contrato_com_digito_ascii(modelo: type[BaseModel], campo: str, valor: str) -> None:
    assert campo not in _campos_recusados(modelo, campo, valor)
