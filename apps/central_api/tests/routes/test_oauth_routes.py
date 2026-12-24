"""Tests for /oauth/device_authorization + /oauth/token routes."""

from typing import Any
from unittest.mock import Mock

import pytest
from fastapi.testclient import TestClient

from cnes_domain.kernel.types import TenantId
from cnes_infra.auth import AccessTokenStore, DeviceCodeStore
from cnes_infra.auth.errors import OAuthError


def _make_app(monkeypatch, *, fixed_now=None):
    if fixed_now is not None:
        from functools import partial

        from central_api import agent_runtime

        monkeypatch.setattr(
            agent_runtime,
            "DeviceCodeStore",
            partial(DeviceCodeStore, now=fixed_now),
        )
        monkeypatch.setattr(
            agent_runtime,
            "AccessTokenStore",
            partial(AccessTokenStore, now=fixed_now),
        )
    from typing import cast

    from fastapi import FastAPI

    from central_api.agent_runtime import AgentStores, install_agent_auth
    from central_api.app import _oauth_error_handler
    from central_api.routes import oauth

    app = FastAPI()
    app.add_exception_handler(OAuthError, cast("Any", _oauth_error_handler))
    app.include_router(oauth.router)
    stores = AgentStores(Mock(), Mock(), Mock())
    install_agent_auth(app, stores, {"AUTH_DEVICE_VERIFICATION_URI": "https://example/activate"})
    return app


def test_device_authorization_retorna_payload_rfc8628(monkeypatch):
    app = _make_app(monkeypatch)
    with TestClient(app) as client:
        r = client.post(
            "/oauth/device_authorization",
            json={"client_id": "agent", "scope": "agent.provision"},
        )
    assert r.status_code == 200
    body = r.json()
    assert "device_code" in body
    assert len(body["device_code"]) == 43
    assert "user_code" in body
    assert len(body["user_code"]) == 9
    assert body["verification_uri"] == "https://example/activate"
    assert body["verification_uri_complete"].endswith(body["user_code"])
    assert body["expires_in"] == 600
    assert body["interval"] == 5


def test_device_authorization_rejeita_client_id_invalido(monkeypatch):
    app = _make_app(monkeypatch)
    with TestClient(app) as client:
        r = client.post(
            "/oauth/device_authorization",
            json={"client_id": "x", "scope": "agent.provision"},
        )
    assert r.status_code == 422


def test_token_retorna_authorization_pending(monkeypatch):
    app = _make_app(monkeypatch)
    with TestClient(app) as client:
        auth = client.post(
            "/oauth/device_authorization",
            json={"client_id": "agent", "scope": "agent.provision"},
        ).json()
        r = client.post(
            "/oauth/token",
            data={
                "grant_type": "urn:ietf:params:oauth:grant-type:device_code",
                "device_code": auth["device_code"],
                "client_id": "agent",
            },
        )
    assert r.status_code == 400
    assert r.json() == {"error": "authorization_pending"}


def test_token_rejeita_grant_type_incorreto(monkeypatch):
    app = _make_app(monkeypatch)
    with TestClient(app) as client:
        r = client.post(
            "/oauth/token",
            data={
                "grant_type": "password",
                "device_code": "x",
                "client_id": "agent",
            },
        )
    assert r.status_code == 400
    assert r.json()["error"] == "unsupported_grant_type"


def test_token_retorna_invalid_grant_para_device_code_desconhecido(monkeypatch):
    app = _make_app(monkeypatch)
    with TestClient(app) as client:
        r = client.post(
            "/oauth/token",
            data={
                "grant_type": "urn:ietf:params:oauth:grant-type:device_code",
                "device_code": "fantasma",
                "client_id": "agent",
            },
        )
    assert r.status_code == 400
    assert r.json()["error"] == "expired_token"


@pytest.mark.asyncio
async def test_token_retorna_access_token_apos_autorizacao(monkeypatch):
    app = _make_app(monkeypatch)
    with TestClient(app) as client:
        auth = client.post(
            "/oauth/device_authorization",
            json={"client_id": "agent", "scope": "agent.provision"},
        ).json()
        await app.state.device_code_store.redeem_user_code(
            auth["user_code"],
            tenant_id=TenantId("presidente-epitacio"),
        )
        r = client.post(
            "/oauth/token",
            data={
                "grant_type": "urn:ietf:params:oauth:grant-type:device_code",
                "device_code": auth["device_code"],
                "client_id": "agent",
            },
        )
    assert r.status_code == 200
    body = r.json()
    assert body["token_type"] == "Bearer"  # noqa: S105
    assert body["expires_in"] == 300
    assert body["refresh_token"] is None
    assert len(body["access_token"]) == 43


def test_token_aciona_slow_down_em_poll_rapido(monkeypatch):
    fake_t = [0.0]
    app = _make_app(monkeypatch, fixed_now=lambda: fake_t[0])
    with TestClient(app) as client:
        auth = client.post(
            "/oauth/device_authorization",
            json={"client_id": "agent", "scope": "agent.provision"},
        ).json()
        fake_t[0] = 0.0
        client.post(
            "/oauth/token",
            data={
                "grant_type": "urn:ietf:params:oauth:grant-type:device_code",
                "device_code": auth["device_code"],
                "client_id": "agent",
            },
        )
        fake_t[0] = 2.0
        r = client.post(
            "/oauth/token",
            data={
                "grant_type": "urn:ietf:params:oauth:grant-type:device_code",
                "device_code": auth["device_code"],
                "client_id": "agent",
            },
        )
    assert r.status_code == 400
    body = r.json()
    assert body["error"] == "slow_down"
    assert body["interval"] == 10
