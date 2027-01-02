"""Competências publicadas, execuções e fontes do tenant autenticado."""

from __future__ import annotations

import logging
from datetime import datetime  # noqa: TC003
from typing import TYPE_CHECKING, Annotated

from botocore.exceptions import BotoCoreError, ClientError
from fastapi import APIRouter, Depends, HTTPException, Query, Response
from pydantic import BaseModel, ConfigDict, Field

from central_api.routes.serving import (
    KNOWN_DATASETS,
    NO_STORE,
    ServingPrincipal,
    get_serving_principal,
    policy_error,
)
from central_api.services import DashboardReads, ServingUnavailable
from cnes_domain.control_plane import AgentState, RunState
from cnes_domain.ports import ServingRequest

if TYPE_CHECKING:
    from collections.abc import Callable

    from central_api.services import RunSummary, SourceReceipt
    from cnes_domain.control_plane import Agent

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/v1/dashboard", tags=["dashboard-reads"])

_ALL_DATASETS = "all"
_UNKNOWN_VERSION = "unknown"
_MAX_RUNS = 50


class _Body(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")


class CompetenceResponse(_Body):
    competencia: str
    run_id: str
    published_at: datetime
    degraded: bool


class VolumeResponse(_Body):
    source_type: str
    file_subtype: str
    rows: int


class RunResponse(_Body):
    run_id: str
    dataset: str
    competencia: str
    state: RunState
    missing_sources: tuple[str, ...]
    created_at: datetime
    published_at: datetime | None
    duration_seconds: int | None = Field(
        description="Da criação à publicação, inclusive a espera por fontes; null sem publicação."
    )
    volumes: tuple[VolumeResponse, ...] | None = Field(
        description="Linhas normalizadas por fonte; null sem publicação ou sem manifesto legível."
    )
    error_codes: tuple[str, ...]


class SourceResponse(_Body):
    dataset: str
    source_type: str
    file_subtype: str
    required: bool
    present: bool
    received_at: datetime | None = Field(
        description="Instante do manifesto, pelo relógio de quem o gerou; null fora da retenção."
    )
    rows: int | None = Field(
        description="Linhas do último envio completo; null quando o último envio é delta."
    )
    agent: str | None


class AgentResponse(_Body):
    agent_id: str
    state: AgentState
    version: str | None
    last_seen_at: datetime | None


class SourcesResponse(_Body):
    competencia: str
    sources: tuple[SourceResponse, ...]
    agents: tuple[AgentResponse, ...]


def get_dashboard_reads() -> DashboardReads:
    """Falha fechado até a composição fornecer as leituras do dashboard."""

    raise HTTPException(status_code=503, detail="dashboard_reads_not_configured")


Principal = Annotated[ServingPrincipal, Depends(get_serving_principal)]
Reads = Annotated[DashboardReads, Depends(get_dashboard_reads)]


def _request(principal: ServingPrincipal, dataset: str) -> ServingRequest:
    return ServingRequest(
        user_id=principal.user_id, tenant_id=principal.tenant_id, dataset_name=dataset
    )


def read_published[T](response: Response, load: Callable[[], T]) -> T:
    """Returns: Resultado de load, com no-store e falhas de leitura traduzidas em HTTP."""
    try:
        result = load()
    except ServingUnavailable as error:
        raise policy_error(error) from error
    except (BotoCoreError, ClientError, OSError) as error:
        # botocore messages carry the endpoint URL, which names the bucket and the object key.
        logger.warning("dashboard_read_failed error=%s", type(error).__name__)
        raise HTTPException(status_code=503, detail="dashboard_read_unavailable") from None
    response.headers["Cache-Control"] = NO_STORE
    return result


@router.get("/competences")
def list_competences(
    response: Response,
    principal: Principal,
    reads: Reads,
    dataset: Annotated[str, Query(json_schema_extra={"enum": sorted(KNOWN_DATASETS)})] = "cnes",
) -> list[CompetenceResponse]:
    """Lista a publicação vigente de cada competência, da mais nova para a mais antiga.

    Publicação fora da retenção do plano é omitida sem aviso; a lista pode vir vazia com 200.
    """

    if dataset not in KNOWN_DATASETS:
        raise HTTPException(status_code=404, detail="dataset_unknown")
    published = read_published(response, lambda: reads.competences(_request(principal, dataset)))
    return [
        CompetenceResponse(
            competencia=item.run.competencia,
            run_id=item.run.run_id,
            published_at=item.published_at,
            degraded=item.run.state is RunState.PUBLISHED_DEGRADED,
        )
        for item in published
    ]


@router.get("/runs")
def list_runs(
    response: Response,
    principal: Principal,
    reads: Reads,
    limit: Annotated[int, Query(ge=1, le=_MAX_RUNS)] = 20,
) -> list[RunResponse]:
    """Lista as últimas execuções do município, da mais nova para a mais antiga.

    Execução fora da retenção do plano é omitida sem aviso; a lista pode vir vazia com 200. Conta a
    data de publicação ou, sem ela, a de criação.
    """

    summaries = read_published(
        response, lambda: reads.runs(_request(principal, _ALL_DATASETS), limit)
    )
    return [_run_response(summary) for summary in summaries]


@router.get("/sources")
def list_sources(
    response: Response,
    principal: Principal,
    reads: Reads,
    competencia: Annotated[str, Query(pattern=r"^[0-9]{4}-(0[1-9]|1[0-2])$")],
) -> SourcesResponse:
    """Mostra o último recebimento de cada fonte na competência e os agentes do município.

    A retenção do plano é decidida por received_at, que vem do relógio do agente. A fonte vencida
    segue presente, sem detalhes; com todas vencidas, a resposta é 403.
    """

    snapshot = read_published(
        response, lambda: reads.sources(_request(principal, _ALL_DATASETS), competencia)
    )
    return SourcesResponse(
        competencia=competencia,
        sources=tuple(_source_response(receipt) for receipt in snapshot.receipts),
        agents=tuple(_agent_response(agent) for agent in snapshot.agents),
    )


def _duration_seconds(summary: RunSummary) -> int | None:
    if summary.published_at is None:
        return None
    return int((summary.published_at - summary.run.created_at).total_seconds())


def _run_response(summary: RunSummary) -> RunResponse:
    run, volumes = summary.run, summary.volumes
    return RunResponse(
        run_id=run.run_id,
        dataset=run.dataset_name,
        competencia=run.competencia,
        state=run.state,
        missing_sources=run.missing_sources,
        created_at=run.created_at,
        published_at=summary.published_at,
        duration_seconds=_duration_seconds(summary),
        volumes=None
        if volumes is None
        else tuple(
            VolumeResponse(
                source_type=item.source_type, file_subtype=item.file_subtype, rows=item.rows
            )
            for item in volumes
        ),
        error_codes=summary.error_codes,
    )


def _source_response(receipt: SourceReceipt) -> SourceResponse:
    source, head = receipt.source, receipt.head
    return SourceResponse(
        dataset=receipt.dataset,
        source_type=source.source_type,
        file_subtype=source.file_subtype,
        required=source.required,
        present=receipt.present,
        received_at=None if head is None else head.created_at,
        rows=receipt.rows,
        agent=None if head is None else head.agent_id,
    )


def _agent_response(agent: Agent) -> AgentResponse:
    return AgentResponse(
        agent_id=agent.agent_id,
        state=agent.state,
        version=None if agent.version == _UNKNOWN_VERSION else agent.version,
        last_seen_at=agent.last_seen_at,
    )
