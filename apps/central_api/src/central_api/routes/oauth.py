"""OAuth routes — device flow na raiz (`router`) + ativação versionada (`activation_router`)."""

import logging
from typing import Protocol

from fastapi import APIRouter, Depends, Form, HTTPException, Request
from pydantic import BaseModel, Field
from starlette.concurrency import run_in_threadpool

from central_api.http.openapi_responses import detail_errors, mixed_errors
from central_api.http.ratelimit import limiter
from cnes_domain.tenant import set_tenant_id
from cnes_domain.types import TenantId
from cnes_infra.auth import (
    DeviceAuthorizationRequest,
    DeviceAuthorizationResponse,
    TokenResponse,
)
from cnes_infra.auth.errors import OAuthError

logger = logging.getLogger(__name__)

router = APIRouter(tags=["oauth"])
activation_router = APIRouter(tags=["oauth"])

_DEVICE_CODE_GRANT = "urn:ietf:params:oauth:grant-type:device_code"


class ActivateConfirmRequest(BaseModel):
    user_code: str = Field(min_length=8, max_length=10, pattern=r"^[A-Z0-9-]{8,10}$")
    tenant_id: TenantId = Field(pattern=r"^[a-z0-9][a-z0-9_-]{0,62}$")


class ActivateConfirmResponse(BaseModel):
    status: str
    expires_in_seconds: int


class ActivationGate(Protocol):
    def __call__(self, request: Request, tenant_id: TenantId) -> str: ...


def get_activation_gate() -> ActivationGate:
    """Raises: HTTPException 401 até o perfil compor o principal de ativação."""
    raise HTTPException(status_code=401, detail="auth_required")


@router.post(
    "/oauth/device_authorization",
    response_model=DeviceAuthorizationResponse,
    responses=detail_errors(400),
)
async def device_authorization(
    body: DeviceAuthorizationRequest,
    request: Request,
) -> DeviceAuthorizationResponse:
    store = request.app.state.device_code_store
    ttl = request.app.state.device_code_ttl
    auth = await store.issue(
        client_id=body.client_id,
        scope=body.scope,
        ttl_seconds=ttl,
    )
    base_uri = request.app.state.verification_uri
    return DeviceAuthorizationResponse(
        device_code=auth.device_code,
        user_code=auth.user_code,
        verification_uri=base_uri,
        verification_uri_complete=f"{base_uri}?code={auth.user_code}",
        expires_in=ttl,
        interval=5,
    )


@router.post("/oauth/token", response_model=TokenResponse, responses=mixed_errors(400))
async def token(
    request: Request,
    grant_type: str = Form(..., json_schema_extra={"minLength": 1}),
    device_code: str = Form(..., json_schema_extra={"minLength": 1}),
    client_id: str = Form(..., json_schema_extra={"minLength": 1}),
) -> TokenResponse:
    if grant_type != _DEVICE_CODE_GRANT:
        raise OAuthError("unsupported_grant_type")
    if client_id != "agent":
        raise OAuthError("invalid_client")
    store = request.app.state.device_code_store
    status = await store.poll_device_code(device_code)
    if status.kind == "slow_down":
        raise OAuthError("slow_down", extra={"interval": status.interval})
    if status.kind == "authorization_pending":
        raise OAuthError("authorization_pending")
    if status.kind == "expired_token":
        raise OAuthError("expired_token")
    if status.kind != "authorized":
        raise OAuthError("invalid_grant")
    access_store = request.app.state.access_token_store
    access_ttl = request.app.state.access_token_ttl
    access_token = await access_store.issue(
        tenant_id=status.tenant_id,
        ttl_seconds=access_ttl,
    )
    return TokenResponse(
        access_token=access_token,
        token_type="Bearer",  # noqa: S106
        expires_in=access_ttl,
        refresh_token=None,
    )


@activation_router.post("/activate/confirm", response_model=ActivateConfirmResponse)
@limiter.limit("10/minute")  # pyright: ignore[reportUnknownMemberType, reportUntypedFunctionDecorator]
async def activate_confirm(
    body: ActivateConfirmRequest,
    request: Request,
    gate: ActivationGate = Depends(get_activation_gate),
) -> ActivateConfirmResponse:
    await run_in_threadpool(gate, request, body.tenant_id)
    set_tenant_id(body.tenant_id)
    store = request.app.state.device_code_store
    ok = await store.redeem_user_code(body.user_code, tenant_id=body.tenant_id)
    if not ok:
        raise HTTPException(status_code=400, detail="invalid_or_expired_user_code")
    logger.info("activation_confirmed")
    return ActivateConfirmResponse(status="approved", expires_in_seconds=300)
