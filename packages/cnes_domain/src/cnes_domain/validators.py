"""Validadores folha do domínio: CPF, CNS, competência e componente de chave."""

from __future__ import annotations

import re
from typing import cast

import icontract


class InvalidCPFError(ValueError):
    pass


class InvalidCNSError(ValueError):
    pass


class InvalidCompetenciaError(ValueError):
    pass


_COMPETENCIA = re.compile(r"^[0-9]{4}-(0[1-9]|1[0-2])$")
_CPF_SEQUENTIAL_INVALID = frozenset(
    {
        "00000000000",
        "11111111111",
        "22222222222",
        "33333333333",
        "44444444444",
        "55555555555",
        "66666666666",
        "77777777777",
        "88888888888",
        "99999999999",
    }
)


def _ascii_digits(value: object, size: int) -> bool:
    return isinstance(value, str) and len(value) == size and value.isascii() and value.isdigit()


def _cpf_ascii(cpf: str) -> bool:
    return cpf.isascii()


def _cns_ascii(cns: str) -> bool:
    return cns.isascii()


def _competencia_int_tem_forma_texto(c: int) -> bool:
    return _COMPETENCIA.fullmatch(f"{c // 100:04d}-{c % 100:02d}") is not None


@icontract.ensure(_cpf_ascii)
def validate_cpf(cpf: str) -> None:
    """:raises InvalidCPFError: CPF fora de 11 dígitos ASCII ou sequencial."""
    if not _ascii_digits(cpf, 11):
        raise InvalidCPFError(f"cpf_invalid cpf={cpf!r}")
    if cpf in _CPF_SEQUENTIAL_INVALID:
        raise InvalidCPFError(f"cpf_sequential cpf={cpf!r}")


@icontract.ensure(_cns_ascii)
def validate_cns(cns: str) -> None:
    """:raises InvalidCNSError: CNS fora de 15 dígitos ASCII."""
    if not _ascii_digits(cns, 15):
        raise InvalidCNSError(f"cns_invalid cns={cns!r}")


@icontract.ensure(_competencia_int_tem_forma_texto)
def validate_competencia(c: int) -> None:
    """:raises InvalidCompetenciaError: competência fora de AAAAMM entre 200001 e 209912."""
    if (
        not isinstance(cast("object", c), int)
        or isinstance(c, bool)
        or c < 200001
        or c > 209912
        or (c % 100) not in range(1, 13)
    ):
        raise InvalidCompetenciaError(f"competencia_invalid value={c}")


def require_non_blank(value: object) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError("blank_value")
    return value


def require_key_component(value: str) -> str:
    require_non_blank(value)
    if value in {".", ".."} or any(char in value for char in "#/\\"):
        raise ValueError("invalid_key_component")
    return value


def _require_competencia(value: str) -> str:
    """:raises ValueError: valor fora de YYYY-MM com dígitos ASCII."""
    if not isinstance(cast("object", value), str) or not _COMPETENCIA.fullmatch(value):
        raise ValueError("invalid_competencia")
    return value


def _competencia_ascii(result: str) -> bool:
    return result.isascii()


# Contracts applied by call, not as decorators: mutmut skips decorated functions.
require_competencia = icontract.ensure(_competencia_ascii)(_require_competencia)
