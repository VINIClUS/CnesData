"""Pedidos de acesso municipal: criação pelo solicitante e decisão pelo gestor."""

import logging
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Annotated, Literal

from fastapi import APIRouter, Depends, HTTPException, Path, Query, Request, Response
from pydantic import BaseModel, StringConstraints

from central_api.http import RATE_LIMITED, detail_errors, limiter
from central_api.routes.tenant_discovery import require_principal
from cnes_domain.control_plane import (
    MANAGER_ROLE,
    AccessReason,
    AccessRequest,
    AccessRequestError,
    AccessRequestErrorCode,
    AccessRequestStatus,
    AccessVerdict,
    NewAccessRequest,
)
from cnes_domain.kernel import TenantId, parse_tenant_id
from cnes_infra import config
from cnes_infra.auth import OidcPrincipal, UserIdentity

if TYPE_CHECKING:
    from collections.abc import Callable

    from cnes_infra.control_plane_store import DynamoDBAccessRequests

logger = logging.getLogger(__name__)


def _no_store(response: Response) -> None:
    response.headers["Cache-Control"] = "private, no-store"


router = APIRouter(tags=["access-requests"], dependencies=[Depends(_no_store)])
review_router = APIRouter(tags=["access-requests"], dependencies=[Depends(_no_store)])

_IBGE6_DIGITS = 6
_CURSOR = r"^[0-9]{20}-[0-9a-f]{32}$"
_HTTP_STATUS = {
    AccessRequestErrorCode.PENDING: 409,
    AccessRequestErrorCode.LIMIT: 409,
    AccessRequestErrorCode.ALREADY_MEMBER: 409,
    AccessRequestErrorCode.DECIDED: 409,
    AccessRequestErrorCode.UNKNOWN: 404,
    AccessRequestErrorCode.NOT_MANAGER: 403,
    AccessRequestErrorCode.UNAVAILABLE: 503,
}

type Principal = Annotated[OidcPrincipal, Depends(require_principal)]


class AccessRequestCreate(BaseModel):
    ibge: Annotated[str, StringConstraints(pattern=r"^[0-9]{6,7}$")]
    reason: AccessReason


class MyAccessRequest(BaseModel):
    request_id: str
    ibge: str
    status: AccessRequestStatus
    created_at: datetime
    decided_at: datetime | None


class ReviewedAccessRequest(BaseModel):
    request_id: str
    requester_email: str | None
    requester_name: str | None
    reason: str
    status: AccessRequestStatus
    created_at: datetime
    decided_at: datetime | None
    decided_by_name: str | None
    previous_status: AccessRequestStatus | None
    previous_decided_at: datetime | None


class AccessRequestPage(BaseModel):
    items: list[ReviewedAccessRequest]
    total: int
    next_cursor: str | None


class AccessRequestDecision(BaseModel):
    decision: Literal["approve", "reject"]


class PageQuery(BaseModel):
    status: Literal["pending", "decided"] = "pending"
    limit: Annotated[int, Query(ge=1, le=100)] = 20
    cursor: Annotated[str, StringConstraints(pattern=_CURSOR)] | None = None


def _create_limit() -> str:
    return config.ACCESS_REQUESTS_RATE_LIMIT


def _decision_limit() -> str:
    return config.ACCESS_DECISIONS_RATE_LIMIT


def _store(request: Request) -> "DynamoDBAccessRequests":
    return request.app.state.runtime.services.access_requests


def _identity(request: Request, principal: OidcPrincipal) -> UserIdentity:
    token = request.headers["Authorization"].partition(" ")[2].strip()
    return request.app.state.oidc_userinfo.identity(token, principal.subject)


def _http_error(error: AccessRequestError) -> HTTPException:
    status = _HTTP_STATUS[error.code]
    if error.code is AccessRequestErrorCode.UNAVAILABLE:
        logger.error("access_requests_unavailable", exc_info=error)
    return HTTPException(status_code=status, detail=error.code.value)


@dataclass(frozen=True, slots=True)
class _Manager:
    tenant_id: TenantId
    principal: OidcPrincipal


def _require_manager(request: Request, principal: Principal) -> _Manager:
    authorized = getattr(request.state, "authorized_tenant", None)
    if authorized is None:
        raise HTTPException(status_code=401, detail="auth_required")
    if authorized.role != MANAGER_ROLE:
        raise HTTPException(status_code=403, detail=AccessRequestErrorCode.NOT_MANAGER.value)
    return _Manager(authorized.tenant_id, principal)


type Manager = Annotated[_Manager, Depends(_require_manager)]


def _mine(request: AccessRequest) -> MyAccessRequest:
    decision = request.decision
    return MyAccessRequest(
        request_id=request.request_id,
        ibge=request.tenant_id,
        status=request.status,
        created_at=request.created_at,
        decided_at=None if decision is None else decision.decided_at,
    )


def _reviewed(request: AccessRequest) -> ReviewedAccessRequest:
    decision, previous = request.decision, request.previous_decision
    return ReviewedAccessRequest(
        request_id=request.request_id,
        requester_email=request.email,
        requester_name=request.name,
        reason=request.reason,
        status=request.status,
        created_at=request.created_at,
        decided_at=None if decision is None else decision.decided_at,
        decided_by_name=None if decision is None else decision.decided_by_name,
        previous_status=None if previous is None else previous.status,
        previous_decided_at=None if previous is None else previous.decided_at,
    )


def _sort_key(request: AccessRequest) -> str:
    decision = request.decision
    instant = request.created_at if decision is None else decision.decided_at
    digits = instant.astimezone(UTC).strftime("%Y%m%d%H%M%S%f")
    return f"{digits}-{request.request_id}"


def _page(requests: tuple[AccessRequest, ...], query: PageQuery) -> AccessRequestPage:
    decided = query.status == "decided"
    selected = sorted(requests, key=_sort_key, reverse=decided)
    after: Callable[[str, str], bool] = str.__lt__ if decided else str.__gt__
    cursor = query.cursor
    remaining = [r for r in selected if cursor is None or after(_sort_key(r), cursor)]
    items = remaining[: query.limit]
    more = len(remaining) > len(items)
    return AccessRequestPage(
        items=[_reviewed(request) for request in items],
        total=len(selected),
        next_cursor=_sort_key(items[-1]) if more else None,
    )


@router.post("", status_code=201, responses={**detail_errors(409), **RATE_LIMITED})
@limiter.limit(_create_limit)  # pyright: ignore[reportUnknownMemberType, reportUntypedFunctionDecorator]
def create_access_request(
    body: AccessRequestCreate, request: Request, principal: Principal
) -> MyAccessRequest:
    identity = _identity(request, principal)
    new = NewAccessRequest(
        tenant_id=parse_tenant_id(body.ibge[:_IBGE6_DIGITS]),
        user_id=principal.subject,
        oidc_issuer=principal.issuer,
        email=identity.email,
        name=identity.name,
        reason=body.reason,
    )
    try:
        created = _store(request).create(new)
    except AccessRequestError as error:
        raise _http_error(error) from None
    logger.info(
        "access_request_created tenant_id=%s request_id=%s", created.tenant_id, created.request_id
    )
    return _mine(created)


@router.get("/mine")
def list_my_access_requests(request: Request, principal: Principal) -> list[MyAccessRequest]:
    try:
        found = _store(request).list_by_user(principal.subject)
    except AccessRequestError as error:
        raise _http_error(error) from None
    return [_mine(item) for item in sorted(found, key=lambda r: r.created_at, reverse=True)]


@review_router.get("")
def list_access_requests(
    request: Request,
    manager: Manager,
    query: Annotated[PageQuery, Query()],
) -> AccessRequestPage:
    try:
        store = _store(request)
        if query.status == "decided":
            found = store.list_decisions(manager.tenant_id)
        else:
            current = store.list_by_tenant(manager.tenant_id)
            found = tuple(item for item in current if item.decision is None)
    except AccessRequestError as error:
        raise _http_error(error) from None
    return _page(found, query)


@review_router.post("/{request_id}/decision", responses={**detail_errors(404, 409), **RATE_LIMITED})
@limiter.shared_limit(_decision_limit, scope="access_request_decision")  # pyright: ignore[reportUnknownMemberType, reportUntypedFunctionDecorator]
def decide_access_request(
    request_id: Annotated[str, Path(pattern=r"^[0-9a-f]{32}$")],
    body: AccessRequestDecision,
    request: Request,
    manager: Manager,
) -> ReviewedAccessRequest:
    principal, store = manager.principal, _store(request)
    approved = body.decision == "approve"
    try:
        store.require_pending(manager.tenant_id, request_id)
        identity = _identity(request, principal)
        verdict = AccessVerdict(
            status=AccessRequestStatus.APPROVED if approved else AccessRequestStatus.REJECTED,
            decided_by=principal.subject,
            decided_by_name=identity.name or identity.email,
        )
        decided = store.decide(manager.tenant_id, request_id, verdict)
    except AccessRequestError as error:
        raise _http_error(error) from None
    logger.info(
        "access_request_decided tenant_id=%s request_id=%s status=%s decided_by=%s",
        decided.tenant_id,
        decided.request_id,
        decided.status,
        principal.subject,
    )
    return _reviewed(decided)
