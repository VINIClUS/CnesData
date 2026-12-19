"""Validadores folha do domínio: CPF, CNS, competência e componente de chave."""

from __future__ import annotations

import re
from typing import cast


class InvalidCPFError(ValueError):
    pass


class InvalidCNSError(ValueError):
    pass


class InvalidCompetenciaError(ValueError):
    pass


_COMPETENCIA = re.compile(r"^\d{4}-(0[1-9]|1[0-2])$")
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


def validate_cpf(cpf: str) -> None:
    if not isinstance(cast("object", cpf), str) or len(cpf) != 11 or not cpf.isdigit():
        raise InvalidCPFError(f"cpf_invalid cpf={cpf!r}")
    if cpf in _CPF_SEQUENTIAL_INVALID:
        raise InvalidCPFError(f"cpf_sequential cpf={cpf!r}")


def validate_cns(cns: str) -> None:
    if not isinstance(cast("object", cns), str) or len(cns) != 15 or not cns.isdigit():
        raise InvalidCNSError(f"cns_invalid cns={cns!r}")


def validate_competencia(c: int) -> None:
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


def require_competencia(value: object) -> str:
    if not isinstance(value, str) or not _COMPETENCIA.fullmatch(value):
        raise ValueError("invalid_competencia")
    return value
