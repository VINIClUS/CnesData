"""Pedido de acesso de um usuário sem membership a um município."""

from __future__ import annotations

from datetime import datetime  # noqa: TC003
from enum import StrEnum
from typing import Annotated

from pydantic import Field, StringConstraints, field_validator

from cnes_domain.control_plane.entities import (
    ControlPlaneModel,
    optional_non_blank,
    require_utc,
)
from cnes_domain.kernel import TenantId, require_non_blank

MANAGER_ROLE = "gestor"
VIEWER_ROLE = "viewer"
MAX_PENDING_PER_USER = 5

# Controls (except newline) and bidi marks forge what the manager reads; fillers look empty.
_FORBIDDEN = r"\u0000-\u0009\u000b-\u001f\u007f-\u009f\u061c\u200e\u200f\u202a-\u202e\u2066-\u2069"
_INVISIBLE = (
    r"\n\u0020\u00a0\u00ad\u0300-\u036f\u115f\u1160\u1680\u17b4\u17b5\u180b-\u180f\u2000-\u200d"
    r"\u2028\u2029\u202f\u205f-\u2065\u206a-\u206f\u2800\u3000\u3164\ufe00-\ufe0f\ufeff"
    r"\uffa0\ufff0-\ufffb"
    "\U0001d173-\U0001d17a\U000e0000-\U000e0fff"
)
type AccessReason = Annotated[
    str,
    StringConstraints(
        strip_whitespace=True,
        min_length=1,
        max_length=500,
        pattern=rf"^[^{_FORBIDDEN}]*[^{_FORBIDDEN}{_INVISIBLE}][^{_FORBIDDEN}]*$",
    ),
]


class AccessRequestStatus(StrEnum):
    PENDING = "pending"
    APPROVED = "approved"
    REJECTED = "rejected"


class AccessRequestErrorCode(StrEnum):
    PENDING = "access_request_pending"
    LIMIT = "access_request_limit"
    ALREADY_MEMBER = "already_member"
    DECIDED = "access_request_decided"
    UNKNOWN = "access_request_unknown"
    NOT_MANAGER = "manager_required"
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
    reason: AccessReason = Field(repr=False)
    _strings = field_validator("user_id", "oidc_issuer")(require_non_blank)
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
    previous_decision: AccessDecision | None = None
    _created_utc = field_validator("created_at")(require_utc)

    @property
    def status(self) -> AccessRequestStatus:
        return AccessRequestStatus.PENDING if self.decision is None else self.decision.status
