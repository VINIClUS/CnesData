"""Mapeamento de erros de /provision/cert para OAuth 400/401/503."""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING, cast
from unittest.mock import MagicMock

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from central_api.app import _oauth_error_handler
from central_api.routes import provision
from cnes_domain.auth.certificates import CertificateConflict, CertificateStoreUnavailable
from cnes_domain.auth.refresh_tokens import (
    RefreshTokenConflict,
    RefreshTokenInvalid,
    RefreshTokenUnavailable,
)
from cnes_domain.kernel.types import TenantId
from cnes_infra.auth import AccessTokenStore, CertAuthority
from cnes_infra.auth.errors import OAuthError

from .agent_flow import csr_pem

if TYPE_CHECKING:
    from starlette.types import ExceptionHandler

_BODY_FINGERPRINT = "fp:host:001"


@pytest.fixture
def stack(session_root_ca):
    cert_path, key_path = session_root_ca
    app = FastAPI()
    app.add_exception_handler(OAuthError, cast("ExceptionHandler", _oauth_error_handler))
    app.include_router(provision.router)
    state = app.state
    state.cert_authority = CertAuthority(
        root_cert_pem=cert_path.read_bytes(),
        root_key_pem=key_path.read_bytes(),
    )
    state.cert_ttl_days = 90
    state.access_token_store = AccessTokenStore()
    state.certificates = MagicMock()
    state.refresh_tokens = MagicMock()
    state.refresh_tokens.create.return_value = "refresh-secret"
    return app


def _post(app: FastAPI, *, token: str | None = None, csr: str | None = None):
    if token is None:
        token = asyncio.run(app.state.access_token_store.issue(tenant_id=TenantId("354130")))
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    body = {"csr_pem": csr or csr_pem(), "machine_fingerprint": _BODY_FINGERPRINT}
    return TestClient(app).post("/provision/cert", headers=headers, json=body)


def test_provisiona_e_grava_certificado_e_refresh(stack: FastAPI) -> None:
    response = _post(stack)
    assert response.status_code == 200
    assert response.json()["refresh_token"] == "refresh-secret"  # noqa: S105
    record = stack.state.certificates.record.call_args.args[0]
    token_input = stack.state.refresh_tokens.create.call_args.args[0]
    assert (record.tenant_id, record.agent_id) == ("354130", token_input.agent_id)
    assert token_input.expires_at - token_input.issued_at == provision.REFRESH_TOKEN_TTL


def test_sem_bearer_responde_401(stack: FastAPI) -> None:
    response = _post(stack, token="")
    assert (response.status_code, response.json()["error"]) == (401, "invalid_token")


def test_access_token_desconhecido_responde_401(stack: FastAPI) -> None:
    response = _post(stack, token="desconhecido")  # noqa: S106
    assert (response.status_code, response.json()["error"]) == (401, "invalid_token")


def test_sem_ca_responde_503_sem_consumir_o_access_token(stack: FastAPI) -> None:
    token = asyncio.run(stack.state.access_token_store.issue(tenant_id=TenantId("354130")))
    authority = stack.state.cert_authority
    stack.state.cert_authority = None
    response = _post(stack, token=token)
    assert response.status_code == 503
    assert response.json()["error_description"] == "cert_authority_unavailable"
    stack.state.cert_authority = authority
    assert _post(stack, token=token).status_code == 200


def test_csr_invalido_responde_400(stack: FastAPI) -> None:
    response = _post(stack, csr="-----BEGIN CERTIFICATE REQUEST-----\nlixo\n")
    assert (response.status_code, response.json()["error"]) == (400, "invalid_request")
    stack.state.certificates.record.assert_not_called()


@pytest.mark.parametrize("error", [CertificateStoreUnavailable(), CertificateConflict()])
def test_registro_de_certificado_indisponivel_responde_503(
    stack: FastAPI,
    error: Exception,
) -> None:
    stack.state.certificates.record.side_effect = error
    response = _post(stack)
    assert response.status_code == 503
    assert response.json()["error_description"] == "agent_store_unavailable"
    stack.state.refresh_tokens.create.assert_not_called()


@pytest.mark.parametrize(
    ("error", "status"),
    [
        (RefreshTokenInvalid("x"), 400),
        (RefreshTokenConflict("x"), 503),
        (RefreshTokenUnavailable("x"), 503),
    ],
)
def test_falha_do_refresh_mapeia_status(stack: FastAPI, error: Exception, status: int) -> None:
    stack.state.refresh_tokens.create.side_effect = error
    assert _post(stack).status_code == status
