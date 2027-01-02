"""Fachada de central_api.http."""

from central_api.http.admin_auth import require_admin_token
from central_api.http.agent_auth import (
    AgentCertIdentity,
    agent_store_unavailable,
    edge_identity_from_cert,
    require_agent_cert,
    require_cert_authority,
)
from central_api.http.openapi_responses import (
    ACCESS_REQUEST_ERRORS,
    ACCESS_REVIEW_ERRORS,
    ACTIVATION_ERRORS,
    ADMIN_RAW_ERRORS,
    AGENT_ERRORS,
    BILLING_ERRORS,
    EDGE_ERRORS,
    LEAD_ERRORS,
    PROVISION_ERRORS,
    RATE_LIMITED,
    SERVING_ERRORS,
    STRING_OR_VALIDATION_422,
    WEBHOOK_ERRORS,
    detail_errors,
    mixed_errors,
)
from central_api.http.ratelimit import limiter, rate_limit_handler, trusted_proxy_configured
from central_api.http.validation_errors import validation_error

__all__ = (
    "ACCESS_REQUEST_ERRORS",
    "ACCESS_REVIEW_ERRORS",
    "ACTIVATION_ERRORS",
    "ADMIN_RAW_ERRORS",
    "AGENT_ERRORS",
    "BILLING_ERRORS",
    "EDGE_ERRORS",
    "LEAD_ERRORS",
    "PROVISION_ERRORS",
    "RATE_LIMITED",
    "SERVING_ERRORS",
    "STRING_OR_VALIDATION_422",
    "WEBHOOK_ERRORS",
    "AgentCertIdentity",
    "agent_store_unavailable",
    "detail_errors",
    "edge_identity_from_cert",
    "limiter",
    "mixed_errors",
    "rate_limit_handler",
    "require_admin_token",
    "require_agent_cert",
    "require_cert_authority",
    "trusted_proxy_configured",
    "validation_error",
)
