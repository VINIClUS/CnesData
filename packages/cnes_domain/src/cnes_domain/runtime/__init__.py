"""Fachada de cnes_domain.runtime."""

from cnes_domain.runtime.config import RE_CNPJ_14, RE_COD_MUN_6, RE_IBGE7, validar_formato
from cnes_domain.runtime.profiles import BillingMode, RuntimeProfile, parse_profile

__all__ = (
    "RE_CNPJ_14",
    "RE_COD_MUN_6",
    "RE_IBGE7",
    "BillingMode",
    "RuntimeProfile",
    "parse_profile",
    "validar_formato",
)
