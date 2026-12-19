"""Tipos de domínio NewType sobre str e seus smart constructors."""

from typing import NewType, cast

from cnes_domain.validators import validate_cns, validate_cpf

TenantId = NewType("TenantId", str)
Competencia = NewType("Competencia", str)
CnesCode = NewType("CnesCode", str)
Cpf = NewType("Cpf", str)
Cns = NewType("Cns", str)
IbgeCode = NewType("IbgeCode", str)

_CNES_CODE_DIGITS = 7
_IBGE_CODE_DIGITS = 6


def parse_tenant_id(raw: str) -> TenantId:
    """Valida o tenant como componente de chave do control plane e do object store.

    Raises:
        ValueError: `blank_value` ou `invalid_key_component`.
    """
    from cnes_domain.control_plane.entities import require_key_component

    return TenantId(require_key_component(raw))


def parse_competencia(raw: str) -> Competencia:
    """Valida competência no formato YYYY-MM.

    Raises:
        ValueError: `invalid_competencia`.
    """
    from cnes_domain.control_plane.entities import require_competencia

    return Competencia(require_competencia(raw))


def parse_cpf(raw: str) -> Cpf:
    """Valida CPF com 11 dígitos, não sequencial.

    Raises:
        InvalidCPFError: CPF inválido.
    """
    validate_cpf(raw)
    return Cpf(raw)


def parse_cns(raw: str) -> Cns:
    """Valida CNS com 15 dígitos.

    Raises:
        InvalidCNSError: CNS inválido.
    """
    validate_cns(raw)
    return Cns(raw)


def parse_cnes_code(raw: str) -> CnesCode:
    """Valida código CNES do estabelecimento com 7 dígitos ASCII.

    Raises:
        ValueError: `cnes_code_invalid`.
    """
    return CnesCode(_require_ascii_digits(raw, _CNES_CODE_DIGITS, "cnes_code"))


def parse_ibge_code(raw: str) -> IbgeCode:
    """Valida código IBGE do município com 6 dígitos ASCII (sem dígito verificador).

    Raises:
        ValueError: `ibge_code_invalid`.
    """
    return IbgeCode(_require_ascii_digits(raw, _IBGE_CODE_DIGITS, "ibge_code"))


def _require_ascii_digits(raw: str, size: int, field: str) -> str:
    value = cast("object", raw)
    digits = isinstance(value, str) and value.isascii() and value.isdigit()
    if not digits or len(raw) != size:
        raise ValueError(f"{field}_invalid value={raw!r}")
    return raw
