"""Dashboard routes: /auth/me e /memberships. Mounted at /api/v1/dashboard in app.py."""

from fastapi import APIRouter, Request

from central_api.http.openapi_responses import detail_errors
from central_api.routes.tenant_discovery import AwsMeResponse, memberships, require_principal

router = APIRouter(tags=["dashboard"])


@router.get("/auth/me", response_model=AwsMeResponse, responses=detail_errors(401))
def auth_me(request: Request) -> AwsMeResponse:
    principal = require_principal(request)
    return AwsMeResponse(
        subject=principal.subject,
        issuer=principal.issuer,
        email=principal.email,
        display_name=principal.display_name,
    )


router.add_api_route(
    "/memberships", memberships, methods=["GET"], responses=detail_errors(401, 503)
)
