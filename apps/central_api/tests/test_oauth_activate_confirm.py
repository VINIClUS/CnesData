"""Tests for /api/v1/activate/confirm — principal do perfil + tenant gate + log + rate limit."""

import logging
from collections.abc import Iterator
from typing import TYPE_CHECKING, cast
from unittest.mock import AsyncMock, MagicMock

import pytest
from fastapi import FastAPI, HTTPException, Request
from fastapi.testclient import TestClient
from slowapi.errors import RateLimitExceeded

from central_api.http.ratelimit import rate_limit_handler
from central_api.routes import oauth
from cnes_domain.kernel.tenant import tenant_id_ctx
from cnes_domain.kernel.types import TenantId

if TYPE_CHECKING:
    from starlette.types import ExceptionHandler

_ACTIVATE = "/api/v1/activate/confirm"
_BODY = {"user_code": "WDJB-MJHT", "tenant_id": "354130"}


def _gate(allowed: tuple[str, ...] = ("354130",), subject: str | None = "user-1"):
    def _authorize(request: Request, tenant_id: TenantId) -> str:
        del request
        if subject is None:
            raise HTTPException(status_code=401, detail="auth_required")
        if tenant_id not in allowed:
            raise HTTPException(status_code=403, detail="tenant_not_allowed")
        return subject

    return _authorize


def _store(redeemed: bool = True) -> MagicMock:
    store = MagicMock()
    store.redeem_user_code = AsyncMock(return_value=redeemed)
    return store


def _build(store: MagicMock, gate=None) -> TestClient:
    app = FastAPI()
    app.state.device_code_store = store
    app.state.limiter = oauth.limiter
    app.add_exception_handler(RateLimitExceeded, cast("ExceptionHandler", rate_limit_handler))
    app.include_router(oauth.activation_router, prefix="/api/v1")
    if gate is not None:
        app.dependency_overrides[oauth.get_activation_gate] = lambda: gate
    return TestClient(app)


def test_aprova_user_code_valido_e_registra_log_estruturado(
    caplog: pytest.LogCaptureFixture,
) -> None:
    store = _store()
    with caplog.at_level(logging.INFO, logger="central_api.routes.oauth"):
        r = _build(store, _gate()).post(_ACTIVATE, json=_BODY)
    assert r.status_code == 200
    assert r.json() == {"status": "approved", "expires_in_seconds": 300}
    store.redeem_user_code.assert_awaited_once_with("WDJB-MJHT", tenant_id=TenantId("354130"))
    assert "activation_confirmed" in caplog.messages
    assert all("WDJB-MJHT" not in message for message in caplog.messages)


def test_log_de_ativacao_nunca_carrega_campos_da_requisicao_ou_do_principal(
    caplog: pytest.LogCaptureFixture,
) -> None:
    injected = "user-1\nactivation_confirmed tenant_id=000000 subject=admin"
    with caplog.at_level(logging.INFO, logger="central_api.routes.oauth"):
        r = _build(_store(), _gate(subject=injected)).post(_ACTIVATE, json=_BODY)
    assert r.status_code == 200
    assert caplog.messages == ["activation_confirmed"]
    assert all("354130" not in record.getMessage() for record in caplog.records)
    assert all("admin" not in record.getMessage() for record in caplog.records)


def test_responde_403_se_gate_recusa_o_tenant() -> None:
    store = _store()
    r = _build(store, _gate()).post(_ACTIVATE, json=_BODY | {"tenant_id": "999999"})
    assert r.status_code == 403
    store.redeem_user_code.assert_not_awaited()


def test_responde_401_sem_principal() -> None:
    store = _store()
    r = _build(store, _gate(subject=None)).post(_ACTIVATE, json=_BODY)
    assert r.status_code == 401
    store.redeem_user_code.assert_not_awaited()


def test_responde_401_sem_gate_composto() -> None:
    r = _build(_store()).post(_ACTIVATE, json=_BODY)
    assert r.status_code == 401
    assert r.json() == {"detail": "auth_required"}


def test_responde_400_se_user_code_invalido_ou_expirado() -> None:
    r = _build(_store(redeemed=False), _gate()).post(_ACTIVATE, json=_BODY)
    assert r.status_code == 400
    assert r.json()["detail"] == "invalid_or_expired_user_code"


def test_valida_formato_user_code() -> None:
    r = _build(_store(), _gate()).post(_ACTIVATE, json=_BODY | {"user_code": "TOO-SHORT-12345"})
    assert r.status_code == 422


@pytest.mark.parametrize("tenant_id", ["354130", "consorcio-alta-paulista_2", "a"])
def test_aceita_tenant_ibge_ou_slug(tenant_id: TenantId) -> None:
    store = _store()
    r = _build(store, _gate(allowed=(tenant_id,))).post(
        _ACTIVATE,
        json=_BODY | {"tenant_id": tenant_id},
    )
    assert r.status_code == 200
    store.redeem_user_code.assert_awaited_once_with("WDJB-MJHT", tenant_id=tenant_id)


@pytest.mark.parametrize(
    "tenant_id",
    ["", "Tenant", "-abc", "abc.def", "abc def", "a" * 64],
)
def test_recusa_tenant_fora_do_formato(tenant_id: TenantId) -> None:
    store = _store()
    r = _build(store, _gate(allowed=(tenant_id,))).post(
        _ACTIVATE,
        json=_BODY | {"tenant_id": tenant_id},
    )
    assert r.status_code == 422
    store.redeem_user_code.assert_not_awaited()


def test_vincula_tenant_do_corpo_antes_de_resgatar() -> None:
    store = _store()
    seen: list[str | None] = []

    async def _redeem(user_code: str, tenant_id: TenantId) -> bool:
        del user_code, tenant_id
        seen.append(tenant_id_ctx.get(None))
        return True

    store.redeem_user_code = _redeem
    token = tenant_id_ctx.set(TenantId("000000"))
    try:
        r = _build(store, _gate()).post(_ACTIVATE, json=_BODY)
    finally:
        tenant_id_ctx.reset(token)
    assert r.status_code == 200
    assert seen == ["354130"]


@pytest.fixture
def _limiter_zerado() -> Iterator[None]:
    oauth.limiter.reset()
    yield
    oauth.limiter.reset()


@pytest.mark.usefixtures("_limiter_zerado")
def test_rota_versionada_aplica_rate_limit_de_10_por_minuto() -> None:
    c = _build(_store(redeemed=False), _gate())

    statuses = [c.post(_ACTIVATE, json=_BODY).status_code for _ in range(10)]
    blocked = c.post(_ACTIVATE, json=_BODY)

    assert statuses == [400] * 10
    assert blocked.status_code == 429
    assert blocked.json() == {"detail": "rate_limited", "retry_after": 60}
    assert blocked.headers["retry-after"] == "60"
