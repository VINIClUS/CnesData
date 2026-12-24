"""Provision routes — POST /provision/cert (cert exchange)."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Final
from uuid import UUID

from cryptography import x509
from cryptography.hazmat.primitives import hashes
from cryptography.x509.oid import NameOID
from fastapi import APIRouter, Request
from pydantic import BaseModel, Field
from starlette.concurrency import run_in_threadpool

from central_api.http.agent_auth import agent_store_unavailable, require_cert_authority
from cnes_domain.auth.certificates import (
    CertificateConflict,
    CertificateRecord,
    CertificateStoreUnavailable,
)
from cnes_domain.refresh_tokens import (
    RefreshTokenConflict,
    RefreshTokenInput,
    RefreshTokenInvalid,
    RefreshTokenUnavailable,
)
from cnes_domain.tenant import set_tenant_id
from cnes_infra.auth import CertProvisionResponse
from cnes_infra.auth.errors import OAuthError

if TYPE_CHECKING:
    from cnes_domain.types import TenantId

router = APIRouter(tags=["provision"])

# Rotation never reissues the refresh token, so it must outlive every rotated certificate.
REFRESH_TOKEN_TTL: Final = timedelta(days=3650)


class ProvisionCertRequest(BaseModel):
    csr_pem: str = Field(min_length=10)
    machine_fingerprint: str = Field(min_length=8, max_length=128)


@dataclass(frozen=True, slots=True)
class IssuedCertificate:
    leaf_pem: bytes
    expires_at: datetime


def _extract_bearer(request: Request) -> str:
    header = request.headers.get("Authorization", "")
    if not header.lower().startswith("bearer "):
        raise OAuthError("invalid_token", status_code=401)
    return header[7:].strip()


def _certificate_record(
    leaf: x509.Certificate, agent_id: str, tenant_id: TenantId
) -> CertificateRecord:
    subject_cn = leaf.subject.get_attributes_for_oid(NameOID.COMMON_NAME)[0].value
    return CertificateRecord(
        tenant_id=tenant_id,
        agent_id=agent_id,
        serial=format(leaf.serial_number, "x"),
        certificate_fingerprint_sha256=leaf.fingerprint(hashes.SHA256()).hex(),
        subject_cn=str(subject_cn),
        issued_at=leaf.not_valid_before_utc,
        expires_at=leaf.not_valid_after_utc,
    )


def issue_recorded_certificate(
    request: Request,
    csr_pem: str,
    agent_id: str,
    tenant_id: TenantId,
) -> IssuedCertificate:
    """Returns: certificado assinado e gravado no registro do perfil.
    Raises: OAuthError 400 (CSR inválido) ou 503 (CA ou registro indisponível).
    """
    authority = require_cert_authority(request)
    ttl_days: int = request.app.state.cert_ttl_days
    try:
        leaf_pem = authority.issue_cert(
            csr_pem=csr_pem.encode(),
            agent_id=agent_id,
            tenant_id=tenant_id,
            ttl_days=ttl_days,
        )
    except ValueError as exc:
        raise OAuthError("invalid_request", description=str(exc)) from exc
    leaf = x509.load_pem_x509_certificate(leaf_pem)
    try:
        request.app.state.certificates.record(_certificate_record(leaf, agent_id, tenant_id))
    except (CertificateConflict, CertificateStoreUnavailable) as error:
        raise agent_store_unavailable() from error
    return IssuedCertificate(leaf_pem=leaf_pem, expires_at=leaf.not_valid_after_utc)


def _create_refresh(request: Request, token_input: RefreshTokenInput) -> str:
    try:
        return request.app.state.refresh_tokens.create(token_input)
    except RefreshTokenInvalid as error:
        raise OAuthError("invalid_request", description="refresh_input_invalid") from error
    except (RefreshTokenConflict, RefreshTokenUnavailable) as error:
        raise agent_store_unavailable() from error


@router.post("/provision/cert", response_model=CertProvisionResponse)
async def provision_cert(
    body: ProvisionCertRequest,
    request: Request,
) -> CertProvisionResponse:
    token_str = _extract_bearer(request)
    authority = require_cert_authority(request)
    access = await request.app.state.access_token_store.consume(token_str)
    if access is None:
        raise OAuthError("invalid_token", status_code=401)
    set_tenant_id(access.tenant_id)
    agent_id = str(UUID(hex=access.agent_id))
    issued = await run_in_threadpool(
        issue_recorded_certificate,
        request,
        body.csr_pem,
        agent_id,
        access.tenant_id,
    )
    now = datetime.now(UTC)
    refresh_token = await run_in_threadpool(
        _create_refresh,
        request,
        RefreshTokenInput(
            agent_id=agent_id,
            tenant_id=access.tenant_id,
            machine_fingerprint=body.machine_fingerprint,
            issued_at=now,
            expires_at=now + REFRESH_TOKEN_TTL,
        ),
    )
    return CertProvisionResponse(
        cert_pem=issued.leaf_pem.decode(),
        ca_chain_pem=authority.root_cert_pem.decode(),
        refresh_token=refresh_token,
        expires_at=issued.expires_at,
    )
