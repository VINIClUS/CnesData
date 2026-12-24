"""Principal de `/api/v1/activate/confirm`: OIDC com membership no tenant."""

from __future__ import annotations

from typing import TYPE_CHECKING

from fastapi import HTTPException

from central_api.auth.aws_oidc import TenantAccessDenied

if TYPE_CHECKING:
    from starlette.requests import Request

    from central_api.auth.aws_oidc import MembershipAuthorizer
    from central_api.routes.oauth import ActivationGate
    from cnes_domain.kernel import TenantId


def aws_activation_gate(authorizer: MembershipAuthorizer) -> ActivationGate:
    """Returns: gate que exige principal OIDC com membership no tenant."""

    def _gate(request: Request, tenant_id: TenantId) -> str:
        principal = getattr(request.state, "principal", None)
        if principal is None:
            raise HTTPException(status_code=401, detail="auth_required")
        try:
            authorizer.authorize(principal, tenant_id)
        except TenantAccessDenied as error:
            raise HTTPException(status_code=403, detail="tenant_not_allowed") from error
        return principal.subject

    return _gate
