"""Testes dos tipos de domínio NewType e seus smart constructors."""

from typing import Any

import pytest
from hypothesis import given
from hypothesis import strategies as st

from cnes_domain.kernel.types import parse_tenant_id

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
    with pytest.raises(ValueError, match=r"^invalid_key_component$"):
        parse_tenant_id(raw)


def test_parse_tenant_id_rejeita_nao_string() -> None:
    bad: Any = 354130
    with pytest.raises(ValueError, match="blank_value"):
        parse_tenant_id(bad)


@given(prefix=_KEY_TEXT, separator=st.sampled_from("#/\\"), suffix=_KEY_TEXT)
def test_parse_tenant_id_rejeita_qualquer_separador_de_chave(
    prefix: str, separator: str, suffix: str
) -> None:
    with pytest.raises(ValueError, match=r"^invalid_key_component$"):
        parse_tenant_id(prefix + separator + suffix)


@given(raw=_KEY_TEXT)
def test_parse_tenant_id_preserva_valor_valido(raw: str) -> None:
    assert parse_tenant_id(raw) == raw


@pytest.mark.parametrize(
    "raw", ["\u0663\u0665\u0664\u0661\u0663\u0660", "35413\u00b2", "354130\n", "354\x00130"]
)
def test_rejeita_tenant_nao_ascii_ou_com_caractere_de_controle(raw: str) -> None:
    with pytest.raises(ValueError, match=r"^invalid_key_component$"):
        parse_tenant_id(raw)


@pytest.mark.parametrize("raw", ["354130", "prod-canary-0123456789abcdef", "_billing"])
def test_aceita_tenant_ascii_imprimivel(raw: str) -> None:
    assert parse_tenant_id(raw) == raw
