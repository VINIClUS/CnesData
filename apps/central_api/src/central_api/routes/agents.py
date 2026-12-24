"""Rota de identidade mTLS dos agents."""

from fastapi import APIRouter, Depends
from pydantic import BaseModel, field_validator

from central_api.http.agent_auth import AgentCertIdentity, require_agent_cert
from cnes_domain.types import TenantId
from cnes_domain.validators import require_key_component

router = APIRouter(tags=["agents"])


class AgentWhoamiResponse(BaseModel):
    tenant_id: TenantId
    agent_id: str
    machine_id: str

    _tenant = field_validator("tenant_id")(require_key_component)


@router.get("/agents/whoami", response_model=AgentWhoamiResponse)
def get_agent_whoami(
    identity: AgentCertIdentity = Depends(require_agent_cert),
) -> AgentWhoamiResponse:
    """Retorna a identidade do cert mTLS; usado pelo smoke do `register`."""
    return AgentWhoamiResponse(
        tenant_id=identity.tenant_id,
        agent_id=identity.agent_id,
        machine_id=identity.machine_id,
    )
