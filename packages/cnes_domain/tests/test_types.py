"""Testes dos tipos de domínio NewType e seus smart constructors."""

from typing import Any

import pytest
from hypothesis import given
from hypothesis import strategies as st

from cnes_domain.types import (
    parse_cnes_code,
    parse_cns,
    parse_competencia,
    parse_cpf,
    parse_ibge_code,
    parse_tenant_id,
)
from cnes_domain.validators import InvalidCNSError, InvalidCPFError

_CANARY_TENANT = "prod-canary-" + "0123456789abcdef" * 2
_KEY_TEXT = st.text(alphabet="abcdefghijklmnopqrstuvwxyz0123456789_-", min_size=1)


@pytest.mark.parametrize("raw", ["354130", _CANARY_TENANT, "tenant-a"])
def test_parse_tenant_id_aceita_componente_de_chave(raw: str) -> None:
    assert parse_tenant_id(raw) == raw


@pytest.mark.parametrize("raw", ["", "   "])
def test_parse_tenant_id_rejeita_vazio(raw: str) -> None:
    with pytest.raises(ValueError, match="blank_value"):
        parse_tenant_id(raw)


@pytest.mark.parametrize("raw", [".", "..", "a/b", "a#b", "a\\b"])
def test_parse_tenant_id_rejeita_componente_de_chave_invalido(raw: str) -> None:
    with pytest.raises(ValueError, match="invalid_key_component"):
        parse_tenant_id(raw)


def test_parse_tenant_id_rejeita_nao_string() -> None:
    bad: Any = 354130
    with pytest.raises(ValueError, match="blank_value"):
        parse_tenant_id(bad)


@given(prefix=_KEY_TEXT, separator=st.sampled_from("#/\\"), suffix=_KEY_TEXT)
def test_parse_tenant_id_rejeita_qualquer_separador_de_chave(
    prefix: str, separator: str, suffix: str
) -> None:
    with pytest.raises(ValueError, match="invalid_key_component"):
        parse_tenant_id(prefix + separator + suffix)


@given(raw=_KEY_TEXT)
def test_parse_tenant_id_preserva_valor_valido(raw: str) -> None:
    assert parse_tenant_id(raw) == raw


def test_parse_competencia_aceita_ano_mes() -> None:
    assert parse_competencia("2026-12") == "2026-12"


@pytest.mark.parametrize("raw", ["202612", "2026-13", "2026-00", "26-12", ""])
def test_parse_competencia_rejeita_formato_invalido(raw: str) -> None:
    with pytest.raises(ValueError, match="invalid_competencia"):
        parse_competencia(raw)


def test_parse_cpf_aceita_onze_digitos() -> None:
    assert parse_cpf("12345678901") == "12345678901"


@pytest.mark.parametrize("raw", ["1234567890", "11111111111", "1234567890a"])
def test_parse_cpf_rejeita_cpf_invalido(raw: str) -> None:
    with pytest.raises(InvalidCPFError):
        parse_cpf(raw)


def test_parse_cns_aceita_quinze_digitos() -> None:
    assert parse_cns("123456789012345") == "123456789012345"


@pytest.mark.parametrize("raw", ["12345678901234", "12345678901234x"])
def test_parse_cns_rejeita_cns_invalido(raw: str) -> None:
    with pytest.raises(InvalidCNSError):
        parse_cns(raw)


def test_parse_cnes_code_aceita_sete_digitos() -> None:
    assert parse_cnes_code("2077485") == "2077485"


_FULLWIDTH_CNES = "\uff12\uff10\uff17\uff17\uff14\uff18\uff15"


@pytest.mark.parametrize("raw", ["207748", "20774850", "207748a", _FULLWIDTH_CNES])
def test_parse_cnes_code_rejeita_codigo_invalido(raw: str) -> None:
    with pytest.raises(ValueError, match="cnes_code_invalid"):
        parse_cnes_code(raw)


def test_parse_ibge_code_aceita_seis_digitos() -> None:
    assert parse_ibge_code("354130") == "354130"


@pytest.mark.parametrize("raw", ["35413", "3541300", "35413x", "٣٥٤١٣٠"])
def test_parse_ibge_code_rejeita_codigo_invalido(raw: str) -> None:
    with pytest.raises(ValueError, match="ibge_code_invalid"):
        parse_ibge_code(raw)


def test_parse_ibge_code_rejeita_nao_string() -> None:
    bad: Any = 354130
    with pytest.raises(ValueError, match="ibge_code_invalid"):
        parse_ibge_code(bad)
