"""Pedido de acesso de um usuário sem membership a um município."""

from __future__ import annotations

from datetime import datetime  # noqa: TC003
from enum import StrEnum

from pydantic import Field, field_validator

from cnes_domain.control_plane.entities import (
    ControlPlaneModel,
    optional_non_blank,
    require_utc,
)
from cnes_domain.kernel import TenantId, require_non_blank

VIEWER_ROLE = "viewer"


class AccessRequestStatus(StrEnum):
    PENDING = "pending"
    APPROVED = "approved"
    REJECTED = "rejected"


class AccessRequestErrorCode(StrEnum):
    PENDING = "access_request_pending"
    ALREADY_MEMBER = "already_member"
    DECIDED = "access_request_decided"
    UNKNOWN = "access_request_unknown"
    UNAVAILABLE = "access_requests_unavailable"


class AccessRequestError(Exception):
    def __init__(self, code: AccessRequestErrorCode) -> None:
        super().__init__(f"code={code}")
        self.code = code


class NewAccessRequest(ControlPlaneModel):
    tenant_id: TenantId
    user_id: str
    oidc_issuer: str
    email: str | None = Field(repr=False)
    name: str | None = Field(repr=False)
    reason: str = Field(min_length=1, max_length=500, repr=False)
    _strings = field_validator("user_id", "oidc_issuer", "reason")(require_non_blank)
    _identity = field_validator("email", "name")(optional_non_blank)


class AccessVerdict(ControlPlaneModel):
    status: AccessRequestStatus
    decided_by: str
    decided_by_name: str | None = Field(repr=False)
    _decided_by = field_validator("decided_by")(require_non_blank)

    @field_validator("status")
    @classmethod
    def _final(cls, value: AccessRequestStatus) -> AccessRequestStatus:
        if value is AccessRequestStatus.PENDING:
            raise ValueError("decision_not_final")
        return value


class AccessDecision(AccessVerdict):
    decided_at: datetime
    _decided_utc = field_validator("decided_at")(require_utc)


class AccessRequest(NewAccessRequest):
    request_id: str = Field(pattern=r"^[0-9a-f]{32}$")
    created_at: datetime
    decision: AccessDecision | None = None
    _created_utc = field_validator("created_at")(require_utc)

    @property
    def status(self) -> AccessRequestStatus:
        return AccessRequestStatus.PENDING if self.decision is None else self.decision.status
