from typing import Any, cast

import pytest
from pydantic import ValidationError

from cnes_domain.profiles import (
    BillingMode,
    ProfileSettings,
    RuntimeProfile,
    parse_profile,
)


def test_aplica_defaults_no_profile_aws() -> None:
    settings = parse_profile({"PROFILE": "aws"})

    assert settings == ProfileSettings(
        profile=RuntimeProfile.AWS,
        billing_mode=BillingMode.DISABLED,
    )


def test_rejeita_profile_ausente() -> None:
    with pytest.raises(ValidationError, match="profile"):
        parse_profile({})


@pytest.mark.parametrize("profile", ["local", "", "gcp"])
def test_rejeita_profile_desconhecido(profile: str) -> None:
    with pytest.raises(ValidationError, match="enum"):
        parse_profile({"PROFILE": profile})


def test_aceita_billing_stripe() -> None:
    settings = parse_profile({"PROFILE": "aws", "BILLING_MODE": "stripe"})

    assert settings.billing_mode is BillingMode.STRIPE


def test_rejeita_billing_mode_invalido() -> None:
    with pytest.raises(ValidationError, match="enum"):
        parse_profile({"PROFILE": "aws", "BILLING_MODE": "paypal"})


def test_ignora_variaveis_nao_mapeadas() -> None:
    settings = parse_profile({"PROFILE": "aws", "TENANT_ID": "354130"})

    assert settings.profile is RuntimeProfile.AWS


def test_impede_mutacao() -> None:
    settings = parse_profile({"PROFILE": "aws"})

    with pytest.raises(ValidationError, match="frozen_instance"):
        cast("Any", settings).billing_mode = BillingMode.STRIPE


def test_rejeita_campo_extra() -> None:
    with pytest.raises(ValidationError, match="extra_forbidden"):
        cast("Any", ProfileSettings)(profile="aws", unexpected=True)
