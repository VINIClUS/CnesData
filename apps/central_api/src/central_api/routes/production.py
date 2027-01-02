"""Produção SUS por competência do tenant autenticado."""

from __future__ import annotations

from typing import Annotated

from fastapi import APIRouter, Query, Response

from central_api.routes.dashboard_reads import Principal, Reads, read_published
from central_api.schemas import ProductionResponse
from cnes_domain.ports import ServingRequest

router = APIRouter(prefix="/api/v1/dashboard", tags=["dashboard-production"])

_ALL_DATASETS = "all"


@router.get("/production")
def read_production(
    response: Response,
    principal: Principal,
    reads: Reads,
    competencia: Annotated[str, Query(pattern=r"^20[0-9]{2}-(0[1-9]|1[0-2])$")],
) -> ProductionResponse:
    """Resume a produção de SIA, BPA e SIHD na competência e o valor das seis últimas.

    Valores em centavos; valor aprovado não representa pagamento. Fonte sem publicação, ou fora da
    retenção do plano, entra em missing_sources e deixa nulo só o que depende dela.
    """

    request = ServingRequest(
        user_id=principal.user_id, tenant_id=principal.tenant_id, dataset_name=_ALL_DATASETS
    )
    found = read_published(response, lambda: reads.production(request, competencia))
    return ProductionResponse.model_validate(found)
