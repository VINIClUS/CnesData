"""Identidade do Edge Agent a partir do certificado mTLS repassado pelo Caddy."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime
from typing import TYPE_CHECKING

from cryptography import x509  # noqa: TC002
from cryptography.hazmat.primitives import hashes
from fastapi import Request  # noqa: TC002

from central_api.http.ratelimit import is_trusted_proxy_peer
from central_api.schemas.raw_api import EdgeIdentity
from cnes_domain.auth.certificates import CertificateKey, CertificateStoreUnavailable
from cnes_domain.refresh_tokens import (
    RefreshTokenContext,
    RefreshTokenInvalid,
    RefreshTokenUnavailable,
)
from cnes_domain.tenant import set_tenant_id
from cnes_infra.auth import (
    CertAuthority,
    extract_peer_cert,
    read_agent_id,
    read_machine_id,
    read_tenant_id,
    verify_peer_cert,
)
from cnes_infra.auth.errors import OAuthError

if TYPE_CHECKING:
    from cnes_domain.types import TenantId


@dataclass(frozen=True, slots=True)
class AgentCertIdentity:
    tenant_id: TenantId
    agent_id: str
    machine_id: str


def require_cert_authority(request: Request) -> CertAuthority:
    """Raises: OAuthError 503 cert_authority_unavailable sem CA configurada."""
    authority: CertAuthority | None = request.app.state.cert_authority
    if authority is None:
        raise OAuthError(
            "temporarily_unavailable",
            description="cert_authority_unavailable",
            status_code=503,
        )
    return authority


def agent_store_unavailable() -> OAuthError:
    """Returns: erro 503 para registro de certificados ou refresh indisponível."""
    return OAuthError(
        "temporarily_unavailable",
        description="agent_store_unavailable",
        status_code=503,
    )


def _require_active(request: Request, identity: AgentCertIdentity, cert: x509.Certificate) -> None:
    now = datetime.now(UTC)
    key = CertificateKey(
        tenant_id=identity.tenant_id,
        agent_id=identity.agent_id,
        serial=format(cert.serial_number, "x"),
    )
    fingerprint = cert.fingerprint(hashes.SHA256()).hex()
    state = request.app.state
    try:
        if not state.certificates.is_active(key, fingerprint, now):
            raise OAuthError("cert_revoked", status_code=401)
        context = RefreshTokenContext(identity.tenant_id, now)
        if not state.refresh_tokens.has_active_for_agent(identity.agent_id, context):
            raise OAuthError("agent_revoked", status_code=401)
    except RefreshTokenInvalid as error:
        raise OAuthError("agent_revoked", status_code=401) from error
    except (CertificateStoreUnavailable, RefreshTokenUnavailable) as error:
        raise agent_store_unavailable() from error


def _verified_cert(request: Request) -> tuple[x509.Certificate, AgentCertIdentity]:
    if not is_trusted_proxy_peer(request):
        raise OAuthError("invalid_token", status_code=401)
    cert = extract_peer_cert(request)
    authority = require_cert_authority(request)
    verify_peer_cert(cert, authority.root_cert_pem, datetime.now(UTC))
    identity = AgentCertIdentity(
        tenant_id=read_tenant_id(cert),
        agent_id=read_agent_id(cert),
        machine_id=read_machine_id(cert),
    )
    set_tenant_id(identity.tenant_id)
    _require_active(request, identity, cert)
    return cert, identity


def require_agent_cert(request: Request) -> AgentCertIdentity:
    """Raises: OAuthError 401 (cert ausente/inválido/revogado) ou 503 (CA/store)."""
    return _verified_cert(request)[1]


def edge_identity_from_cert(request: Request) -> EdgeIdentity:
    """Returns: EdgeIdentity com fingerprint SHA-256 do DER. Raises: como require_agent_cert."""
    cert, identity = _verified_cert(request)
    return EdgeIdentity(
        tenant_id=identity.tenant_id,
        agent_id=identity.agent_id,
        certificate_fingerprint=cert.fingerprint(hashes.SHA256()).hex(),
    )
