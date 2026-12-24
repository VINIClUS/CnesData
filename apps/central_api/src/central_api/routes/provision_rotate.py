"""Cert rotation route — POST /provision/cert/rotate (mTLS-gated)."""

from __future__ import annotations

from typing import Annotated

from fastapi import APIRouter, Depends, Request
from starlette.concurrency import run_in_threadpool

from central_api.http.agent_auth import (
    AgentCertIdentity,
    require_agent_cert,
    require_cert_authority,
)
from central_api.routes.provision import issue_recorded_certificate
from cnes_domain.tenant import set_tenant_id
from cnes_infra.auth import CertRotateRequest, CertRotateResponse

router = APIRouter(tags=["provision"])


@router.post("/provision/cert/rotate", response_model=CertRotateResponse)
async def provision_cert_rotate(
    body: CertRotateRequest,
    request: Request,
    identity: Annotated[AgentCertIdentity, Depends(require_agent_cert)],
) -> CertRotateResponse:
    set_tenant_id(identity.tenant_id)
    issued = await run_in_threadpool(
        issue_recorded_certificate,
        request,
        body.csr_pem,
        identity.agent_id,
        identity.tenant_id,
    )
    return CertRotateResponse(
        cert_pem=issued.leaf_pem.decode(),
        ca_chain_pem=require_cert_authority(request).root_cert_pem.decode(),
        expires_at=issued.expires_at,
    )
