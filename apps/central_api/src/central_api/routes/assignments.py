"""Panorama, força de trabalho e vínculos reconciliados do tenant autenticado."""

from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import TYPE_CHECKING, Annotated, Any

from fastapi import APIRouter, Depends, HTTPException, Path, Query, Request, Response
from fastapi.exceptions import RequestValidationError
from fastapi.routing import APIRoute
from starlette.requests import ClientDisconnect

from central_api.http import ConcurrencyGate, detail_errors
from central_api.routes.dashboard_reads import Principal, Reads, read_published
from central_api.schemas import (
    COMPETENCIA_PATTERN,
    AssignmentDetail,
    AssignmentItem,
    EstablishmentCounts,
    FieldComparison,
    FieldCounts,
    HoursCount,
    OccupationCount,
    OverviewResponse,
    ReceivedAt,
    SearchBody,
    SearchResponse,
    SituationCounts,
    WorkforceResponse,
)
from central_api.services import (
    ATTRIBUTES,
    CNES_DATASET,
    HOURS_RANGES,
    WITHHELD,
    Attribute,
    AttributeName,
    ComparisonUnavailable,
    HoursBand,
    SearchFilters,
    Situation,
    assignment_id,
)
from cnes_domain.ports import ServingRequest

if TYPE_CHECKING:
    from collections.abc import Callable, Coroutine

    from central_api.routes.serving import ServingPrincipal
    from central_api.services import DashboardReads, PublishedAssignments

logger = logging.getLogger(__name__)

_MASKED_DIGITS = 4
# The API container has 1 GB; docs/architecture/assignments.md has the measurement.
_MAX_ACTIVE = 4
_MAX_WAIT_SECONDS = 3.0
_SEARCH = "/assignments/search"
_DETAIL = "/assignments/{assignment_id}"


def build_gate() -> ConcurrencyGate:
    """Returns: Teto das rotas de vínculos, um por aplicação."""
    return ConcurrencyGate(_MAX_ACTIVE, _MAX_WAIT_SECONDS)


class _PrivateRoute(APIRoute):
    """Limita execuções simultâneas; o 422 não devolve o valor, que pode ser nome ou CNS."""

    def get_route_handler(self) -> Callable[[Request], Coroutine[Any, Any, Response]]:
        handler = super().get_route_handler()

        async def private(request: Request) -> Response:
            # Reading the body first keeps a slow client from holding a slot.
            try:
                await request.body()
            except ClientDisconnect:
                raise HTTPException(status_code=400, detail="client_disconnected") from None
            gate: ConcurrencyGate = request.app.state.assignments_gate
            try:
                async with gate.slot():
                    return await handler(request)
            except RequestValidationError as error:
                kept = [
                    {key: item[key] for key in ("type", "loc", "msg")} for item in error.errors()
                ]
                raise RequestValidationError(kept) from None

        return private


router = APIRouter(
    prefix="/api/v1/dashboard", tags=["dashboard-assignments"], route_class=_PrivateRoute
)

Competencia = Annotated[str, Query(pattern=COMPETENCIA_PATTERN)]


@dataclass(frozen=True, slots=True)
class _Target:
    assignment_id: str
    competencia: str


def _target(
    assignment_id: Annotated[str, Path(max_length=400)], competencia: Competencia
) -> _Target:
    return _Target(assignment_id, competencia)


@router.get("/overview")
def read_overview(
    response: Response, principal: Principal, reads: Reads, competencia: Competencia
) -> OverviewResponse:
    """Resume profissionais, estabelecimentos e a comparação entre o CNES local e o nacional."""

    def build(found: PublishedAssignments) -> OverviewResponse:
        counts, fields = found.counts(), found.fields()
        return OverviewResponse(
            competencia=competencia,
            run_id=found.publication.run.run_id,
            published_at=found.publication.published_at,
            missing_sources=found.publication.run.missing_sources,
            professionals=counts.professionals,
            establishments=counts.establishments,
            local_assignments=counts.local_assignments,
            national_assignments=counts.national_assignments,
            situations=_situations(found.situations()),
            fields=None if fields is None else FieldCounts.model_validate(fields),
            received_at=_received_at(reads, found),
            by_establishment=tuple(
                EstablishmentCounts(
                    cnes=item.cnes,
                    name=item.name,
                    local_assignments=item.local_assignments,
                    national_assignments=item.national_assignments,
                    situations=_situations(item.situations),
                )
                for item in found.establishments()
            ),
        )

    return read_published(response, lambda: build(_published(reads, principal, competencia)))


@router.get("/workforce")
def read_workforce(
    response: Response, principal: Principal, reads: Reads, competencia: Competencia
) -> WorkforceResponse:
    """Distribui os vínculos locais por grupo de ocupação e por faixa de carga horária."""

    def build(found: PublishedAssignments) -> WorkforceResponse:
        counts = found.counts()
        return WorkforceResponse(
            competencia=competencia,
            run_id=found.publication.run.run_id,
            published_at=found.publication.published_at,
            professionals=counts.professionals,
            local_assignments=counts.local_assignments,
            occupations=tuple(
                OccupationCount(group=group, assignments=total)
                for group, total in found.occupations().items()
            ),
            hours=tuple(_hours_count(band, total) for band, total in found.hours().items()),
        )

    return read_published(response, lambda: build(_published(reads, principal, competencia)))


@router.post(_SEARCH, responses=detail_errors(409))
def search_assignments(
    response: Response, principal: Principal, reads: Reads, body: SearchBody
) -> SearchResponse:
    """Busca vínculos por situação, campo, estabelecimento, ocupação, carga horária e termo."""

    filters = SearchFilters(
        body.status, body.field, body.cnes, body.occupation, body.hours_band, body.q
    )

    def build(found: PublishedAssignments) -> SearchResponse:
        page = found.search(filters, (body.page - 1) * body.page_size, body.page_size)
        run_id = found.publication.run.run_id
        return SearchResponse(
            competencia=body.competencia,
            run_id=run_id,
            page=body.page,
            page_size=body.page_size,
            total=page.total,
            counts=_situations(page.situations),
            items=tuple(_item(run_id, row) for row in page.rows),
        )

    try:
        result = read_published(
            response, lambda: build(_published(reads, principal, body.competencia))
        )
    except ComparisonUnavailable:
        raise HTTPException(status_code=409, detail="comparison_unavailable") from None
    _log_access(principal, _SEARCH, result.run_id, len(result.items))
    return result


@router.get(_DETAIL)
def read_assignment(
    response: Response,
    principal: Principal,
    reads: Reads,
    target: Annotated[_Target, Depends(_target)],
) -> AssignmentDetail:
    """Compara os valores local e nacional de um vínculo da publicação vigente."""

    def build(found: PublishedAssignments) -> tuple[str, AssignmentDetail]:
        row = found.find(target.assignment_id)
        if row is None:
            raise HTTPException(status_code=404, detail="assignment_not_found")
        detail = AssignmentDetail(
            id=target.assignment_id,
            competencia=target.competencia,
            published_at=found.publication.published_at,
            name=row["name"],
            cns=mask_cns(row["cns"]),
            cnes=row["cnes"],
            establishment=row["establishment"],
            status=row["situation"],
            fields=_comparisons(row),
            received_at=_received_at(reads, found),
        )
        return found.publication.run.run_id, detail

    run_id, detail = read_published(
        response, lambda: build(_published(reads, principal, target.competencia))
    )
    _log_access(principal, _DETAIL, run_id, 1)
    return detail


def mask_cns(cns: str | None) -> str | None:
    """Returns: CNS só com os 4 últimos dígitos; nulo se a máscara o mostraria inteiro."""
    text = (cns or "").strip()
    return f"•••• {text[-_MASKED_DIGITS:]}" if len(text) > _MASKED_DIGITS else None


def _published(
    reads: DashboardReads, principal: ServingPrincipal, competencia: str
) -> PublishedAssignments:
    request = ServingRequest(
        user_id=principal.user_id, tenant_id=principal.tenant_id, dataset_name=CNES_DATASET
    )
    found = reads.assignments(request, competencia)
    if found is None:
        raise HTTPException(status_code=404, detail="competence_not_published")
    return found


def _received_at(reads: DashboardReads, found: PublishedAssignments) -> ReceivedAt:
    received = reads.receipts(found)
    return ReceivedAt(local=received.get("CNES_LOCAL"), national=received.get("CNES_NACIONAL"))


def _log_access(principal: ServingPrincipal, route: str, run_id: str, rows: int) -> None:
    logger.info(
        "pii_access tenant_id=%s subject=%s route=%s run_id=%s rows=%d",
        principal.tenant_id,
        principal.user_id,
        f"{router.prefix}{route}",
        run_id,
        rows,
    )


def _situations(found: dict[Situation, int] | None) -> SituationCounts | None:
    return None if found is None else SituationCounts.model_validate(found)


def _hours_count(band: HoursBand, total: int) -> HoursCount:
    limits = HOURS_RANGES.get(band)
    return HoursCount(
        band=band,
        min_hours=None if limits is None else limits.minimum,
        max_hours=None if limits is None else limits.maximum,
        assignments=total,
    )


def _item(run_id: str, row: dict[str, Any]) -> AssignmentItem:
    return AssignmentItem(
        id=assignment_id(run_id, row["position"]),
        name=row["name"],
        cns=mask_cns(row["cns"]),
        cnes=row["cnes"],
        establishment=row["establishment"],
        occupation_local=row["occupation_local"],
        occupation_national=row["occupation_national"],
        hours_local=row["hours_total_local"],
        hours_national=row["hours_total_national"],
        status=row["situation"],
        differences=tuple(item for item in _comparisons(row) if item.differs),
    )


def _comparisons(row: dict[str, Any]) -> tuple[FieldComparison, ...]:
    # Sex, CPF and a social name only show up when they explain why the row is "different".
    explanatory = WITHHELD | {AttributeName.SOCIAL_NAME}
    return tuple(
        _comparison(item, row)
        for item in ATTRIBUTES
        if item.name not in explanatory or row[f"{item.name}_differs"]
    )


def _comparison(item: Attribute, row: dict[str, Any]) -> FieldComparison:
    both = row["in_local"] and row["in_national"]
    differs = row[f"{item.name}_differs"]
    # The registered name of someone with a social name is not shown, only that it differs.
    withheld = item.name in WITHHELD or (item.name is AttributeName.NAME and row["has_social_name"])
    local: Any = None if withheld else row[f"{item.name}_local"]
    national: Any = None if withheld else row[f"{item.name}_national"]
    difference = local - national if item.hours and both and None not in {local, national} else None
    return FieldComparison(
        attribute=item.name,
        field=item.group,
        local=None if local is None else str(local),
        national=None if national is None else str(national),
        differs=differs if both else None,
        difference=difference,
        withheld=withheld,
    )
