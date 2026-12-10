"""Configuração imutável do profile de execução."""

from collections.abc import Mapping
from enum import StrEnum

from pydantic import BaseModel, ConfigDict


class RuntimeProfile(StrEnum):
    AWS = "aws"


class BillingMode(StrEnum):
    DISABLED = "disabled"
    STRIPE = "stripe"


class ProfileSettings(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")

    profile: RuntimeProfile
    billing_mode: BillingMode = BillingMode.DISABLED


_ENV_FIELDS = {
    "BILLING_MODE": "billing_mode",
    "PROFILE": "profile",
}


def parse_profile(env: Mapping[str, str]) -> ProfileSettings:
    """Args: env: Variáveis ambientais disponíveis.
    Returns: Configuração validada e imutável.
    Raises: ValidationError: Quando PROFILE falta ou a configuração é inválida.
    """
    values = {field: env[name] for name, field in _ENV_FIELDS.items() if name in env}
    return ProfileSettings.model_validate(values)


__all__ = [
    "BillingMode",
    "ProfileSettings",
    "RuntimeProfile",
    "parse_profile",
]
