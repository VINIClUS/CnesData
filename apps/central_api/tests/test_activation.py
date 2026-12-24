"""Gate de ativação aws: OIDC com membership."""

from types import SimpleNamespace
from typing import Any
from unittest.mock import MagicMock

import pytest
from fastapi import HTTPException

from central_api.activation import aws_activation_gate
from central_api.auth.aws_oidc import TenantAccessDenied
from cnes_domain.kernel.types import TenantId


def _request(principal: object = None) -> Any:
    return SimpleNamespace(state=SimpleNamespace(principal=principal))


def test_gate_aws_exige_principal_oidc() -> None:
    with pytest.raises(HTTPException) as caught:
        aws_activation_gate(MagicMock())(_request(), TenantId("354130"))
    assert (caught.value.status_code, caught.value.detail) == (401, "auth_required")


def test_gate_aws_recusa_tenant_sem_membership() -> None:
    authorizer = MagicMock()
    authorizer.authorize.side_effect = TenantAccessDenied("membership_missing")
    with pytest.raises(HTTPException) as caught:
        aws_activation_gate(authorizer)(_request(SimpleNamespace(subject="u")), TenantId("354130"))
    assert (caught.value.status_code, caught.value.detail) == (403, "tenant_not_allowed")


def test_gate_aws_devolve_subject_autorizado() -> None:
    authorizer = MagicMock()
    principal = SimpleNamespace(subject="user-oidc")
    assert aws_activation_gate(authorizer)(_request(principal), TenantId("354130")) == "user-oidc"
    authorizer.authorize.assert_called_once_with(principal, "354130")
