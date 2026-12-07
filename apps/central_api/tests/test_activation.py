"""Gates de ativação por perfil: OIDC com membership (aws) e sessão local."""
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import MagicMock

import pytest
from fastapi import HTTPException

from central_api.activation import aws_activation_gate, local_activation_gate
from central_api.auth.aws_oidc import TenantAccessDenied


def _request(principal: object = None, cookies: dict[str, str] | None = None) -> Any:
    return SimpleNamespace(state=SimpleNamespace(principal=principal), cookies=cookies or {})


def test_gate_aws_exige_principal_oidc() -> None:
    with pytest.raises(HTTPException) as caught:
        aws_activation_gate(MagicMock())(_request(), "354130")
    assert (caught.value.status_code, caught.value.detail) == (401, "auth_required")


def test_gate_aws_recusa_tenant_sem_membership() -> None:
    authorizer = MagicMock()
    authorizer.authorize.side_effect = TenantAccessDenied("membership_missing")
    with pytest.raises(HTTPException) as caught:
        aws_activation_gate(authorizer)(_request(SimpleNamespace(subject="u")), "354130")
    assert (caught.value.status_code, caught.value.detail) == (403, "tenant_not_allowed")


def test_gate_aws_devolve_subject_autorizado() -> None:
    authorizer = MagicMock()
    principal = SimpleNamespace(subject="user-oidc")
    assert aws_activation_gate(authorizer)(_request(principal), "354130") == "user-oidc"
    authorizer.authorize.assert_called_once_with(principal, "354130")


def test_gate_local_devolve_usuario_do_proprio_tenant() -> None:
    service = MagicMock()
    service.resolve_session.return_value = SimpleNamespace(tenant_id="354130", user_id="user-1")
    request = _request(cookies={"cnesdata_session": "token"})
    assert local_activation_gate(cast("Any", service))(request, "354130") == "user-1"
