"""Formato de tenant aceito pela porta de refresh."""

from datetime import UTC, datetime

import pytest

from cnes_domain.auth.refresh_tokens import (
    RefreshTokenContext,
    RefreshTokenInput,
    RefreshTokenInvalid,
    validate_refresh_token,
    validate_refresh_token_context,
)
from cnes_domain.kernel.types import TenantId

_AGENT = "22222222-2222-4222-8222-222222222222"
_NOW = datetime(2026, 1, 2, tzinfo=UTC)
_LATER = datetime(2026, 2, 2, tzinfo=UTC)


@pytest.mark.parametrize("tenant", ["354130", "pilot-sp", "a", "t_1", "a" * 63])
def test_aceita_tenant_ibge_ou_slug(tenant: TenantId) -> None:
    validate_refresh_token_context("segredo", RefreshTokenContext(tenant, _NOW))
    validate_refresh_token(RefreshTokenInput(_AGENT, tenant, "fp", _NOW, _LATER))


@pytest.mark.parametrize(
    "tenant",
    ["", "Pilot", "pilot sp", "pilot/sp", "-pilot", "_pilot", "a" * 64, "354130\n"],
)
def test_recusa_tenant_fora_do_formato(tenant: TenantId) -> None:
    with pytest.raises(RefreshTokenInvalid):
        validate_refresh_token_context("segredo", RefreshTokenContext(tenant, _NOW))
    with pytest.raises(RefreshTokenInvalid):
        validate_refresh_token(RefreshTokenInput(_AGENT, tenant, "fp", _NOW, _LATER))


def test_agent_continua_exigindo_uuid() -> None:
    with pytest.raises(RefreshTokenInvalid):
        validate_refresh_token(RefreshTokenInput("354130", TenantId("354130"), "fp", _NOW, _LATER))
