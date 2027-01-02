"""cnes_infra.auth — OAuth Device Flow + mTLS cert provisioning."""

from cnes_infra.auth.access_tokens import AccessTokenStore
from cnes_infra.auth.ca import CertAuthority
from cnes_infra.auth.device_codes import DeviceCodeStore
from cnes_infra.auth.dynamodb_certificates import DynamoDBCertificateRegister
from cnes_infra.auth.dynamodb_memberships import DynamoDBMembershipCandidates
from cnes_infra.auth.dynamodb_refresh_tokens import DynamoDBRefreshTokenStore
from cnes_infra.auth.errors import OAuthError
from cnes_infra.auth.jwt import TokenInvalid
from cnes_infra.auth.models import (
    CertProvisionResponse,
    CertRotateRequest,
    CertRotateResponse,
    DeviceAuthorizationRequest,
    DeviceAuthorizationResponse,
    TokenResponse,
)
from cnes_infra.auth.oidc import OidcPrincipal, OidcVerifier
from cnes_infra.auth.peer_cert import (
    extract_peer_cert,
    read_agent_id,
    read_machine_id,
    read_tenant_id,
    verify_peer_cert,
)
from cnes_infra.auth.userinfo import OidcUserInfo, UserIdentity

__all__ = (
    "AccessTokenStore",
    "CertAuthority",
    "CertProvisionResponse",
    "CertRotateRequest",
    "CertRotateResponse",
    "DeviceAuthorizationRequest",
    "DeviceAuthorizationResponse",
    "DeviceCodeStore",
    "DynamoDBCertificateRegister",
    "DynamoDBMembershipCandidates",
    "DynamoDBRefreshTokenStore",
    "OAuthError",
    "OidcPrincipal",
    "OidcUserInfo",
    "OidcVerifier",
    "TokenInvalid",
    "TokenResponse",
    "UserIdentity",
    "extract_peer_cert",
    "read_agent_id",
    "read_machine_id",
    "read_tenant_id",
    "verify_peer_cert",
)
