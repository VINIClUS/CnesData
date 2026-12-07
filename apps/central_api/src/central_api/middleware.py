"""AuthMiddleware: principal OIDC e gate de tenant das rotas do dashboard."""
import logging
from typing import TYPE_CHECKING

from starlette.concurrency import run_in_threadpool
from starlette.middleware.base import BaseHTTPMiddleware, RequestResponseEndpoint
from starlette.requests import Request
from starlette.responses import JSONResponse, Response

from central_api.auth.aws_oidc import TenantAccessDenied
from cnes_domain.tenant import set_tenant_id
from cnes_infra.auth.jwt import TokenInvalid

if TYPE_CHECKING:
    from cnes_infra.auth.oidc import OidcPrincipal, OidcVerifier

logger = logging.getLogger(__name__)

_HEALTH_PATH = "/api/v1/system/health"
_READY_PATH = "/health/ready"
_TENANT_SCOPED_PREFIX = "/api/v1/dashboard/"
_DISCOVERY_PATHS = frozenset({
    "/api/v1/dashboard/auth/me", "/api/v1/dashboard/memberships",
})

class AuthMiddleware(BaseHTTPMiddleware):

    async def dispatch(
        self, request: Request, call_next: RequestResponseEndpoint,
    ) -> Response:
        path = request.url.path
        if path.startswith(("/oauth/", "/provision/", "/api/v1/public/")) or path == _READY_PATH:
            return await call_next(request)
        verifier = getattr(request.app.state, "oidc_verifier", None)
        if verifier is not None:
            response = await self._dispatch_oidc(request, call_next, verifier)
            if request.method == "GET" and path in _DISCOVERY_PATHS:
                response.headers["Cache-Control"] = "private, no-store"
            return response
        return await call_next(request)

    async def _dispatch_oidc(
        self, request: Request, call_next: RequestResponseEndpoint, verifier: "OidcVerifier",
    ) -> Response:
        path = request.url.path
        if path == _HEALTH_PATH:
            return await call_next(request)
        tenant_scoped = path.startswith(_TENANT_SCOPED_PREFIX)
        header = request.headers.get("Authorization", "")
        if not header.lower().startswith("bearer "):
            if tenant_scoped:
                return _deny(401, "auth_required")
            return await call_next(request)
        try:
            principal = await run_in_threadpool(verifier.verify, header[7:].strip())
        except TokenInvalid as e:
            logger.warning("oidc_token_invalid reason=%s", e)
            return _deny(401, "token_invalid")
        request.state.principal = principal
        discovery = request.method == "GET" and path in _DISCOVERY_PATHS
        if tenant_scoped and not discovery:
            return await self._authorize_tenant(request, call_next, principal)
        return await call_next(request)

    async def _authorize_tenant(
        self, request: Request, call_next: RequestResponseEndpoint, principal: "OidcPrincipal",
    ) -> Response:
        requested = request.headers.get("X-Tenant-Id", "").strip()
        if not requested:
            return _deny(400, "tenant_header_required")
        authorizer = request.app.state.runtime.services.membership_authorizer
        try:
            authorized = await run_in_threadpool(authorizer.authorize, principal, requested)
        except TenantAccessDenied as e:
            logger.warning("tenant_access_denied code=%s", e.code)
            return _deny(403, "tenant_not_allowed")
        request.state.authorized_tenant = authorized
        set_tenant_id(authorized.tenant_id)
        return await call_next(request)


def _deny(status_code: int, detail: str) -> JSONResponse:
    return JSONResponse(status_code=status_code, content={"detail": detail})


def increment_query_count() -> None:
    """No-op: hook de cnes_infra.storage.query_counter até a remoção do storage legado."""
