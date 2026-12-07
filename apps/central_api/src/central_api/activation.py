"""Principal de `/api/v1/activate/confirm` por perfil: sessão local ou OIDC com membership."""
from __future__ import annotations

from typing import TYPE_CHECKING

from fastapi import HTTPException

from central_api.auth.aws_oidc import TenantAccessDenied
from central_api.routes.local_auth import SESSION_COOKIE_NAME
from cnes_infra.auth.local_auth import AuthenticationRejected

if TYPE_CHECKING:
    from starlette.requests import Request

    from central_api.auth.aws_oidc import MembershipAuthorizer
    from central_api.routes.oauth import ActivationGate
    from cnes_infra.auth.local_auth import AuthenticatedPrincipal, LocalAuthService


def session_principal(service: LocalAuthService, request: Request) -> AuthenticatedPrincipal:
    """Raises: HTTPException 401 session_required ou session_invalid."""
    token = request.cookies.get(SESSION_COOKIE_NAME)
    if token is None:
        raise HTTPException(status_code=401, detail="session_required")
    try:
        return service.resolve_session(token)
    except AuthenticationRejected as error:
        raise HTTPException(status_code=401, detail="session_invalid") from error


def local_activation_gate(service: LocalAuthService) -> ActivationGate:
    """Returns: gate que exige sessão local do próprio tenant."""

    def _gate(request: Request, tenant_id: str) -> str:
        principal = session_principal(service, request)
        if principal.tenant_id != tenant_id:
            raise HTTPException(status_code=403, detail="tenant_not_allowed")
        return principal.user_id

    return _gate


def aws_activation_gate(authorizer: MembershipAuthorizer) -> ActivationGate:
    """Returns: gate que exige principal OIDC com membership no tenant."""

    def _gate(request: Request, tenant_id: str) -> str:
        principal = getattr(request.state, "principal", None)
        if principal is None:
            raise HTTPException(status_code=401, detail="auth_required")
        try:
            authorizer.authorize(principal, tenant_id)
        except TenantAccessDenied as error:
            raise HTTPException(status_code=403, detail="tenant_not_allowed") from error
        return principal.subject

    return _gate
