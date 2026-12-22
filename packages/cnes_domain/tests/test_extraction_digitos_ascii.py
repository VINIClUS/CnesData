"""Regressão: parâmetros de extração aceitam só dígitos ASCII (#776)."""

import pytest
from pydantic import ValidationError

from cnes_domain.models.extraction import ExtractionParams

_ARABIC_INDIC = str.maketrans("0123456789", "".join(map(chr, range(0x0660, 0x066A))))


@pytest.mark.parametrize(
    ("campo", "valor"),
    [
        ("competencia", "2026".translate(_ARABIC_INDIC) + "-09"),
        ("cod_municipio", "354130".translate(_ARABIC_INDIC)),
    ],
)
def test_rejeita_parametro_de_extracao_com_digito_nao_ascii(campo: str, valor: str) -> None:
    with pytest.raises(ValidationError) as erro:
        ExtractionParams.model_validate({campo: valor})
    assert (campo,) in {
        item["loc"] for item in erro.value.errors() if item["type"] == "string_pattern_mismatch"
    }
