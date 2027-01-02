"""Contratos das rotas de panorama, força de trabalho e vínculos."""

from __future__ import annotations

from datetime import datetime  # noqa: TC003
from typing import Final

from pydantic import BaseModel, ConfigDict, Field

from central_api.services import (  # noqa: TC001
    AttributeName,
    DifferenceField,
    HoursBand,
    OccupationGroup,
    Situation,
)

COMPETENCIA_PATTERN: Final = r"^[0-9]{4}-(0[1-9]|1[0-2])$"


class _Body(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")


class SituationCounts(_Body):
    match: int
    different: int
    local_only: int
    national_only: int


class FieldCounts(_Body):
    weekly_hours: int
    occupation: int
    bond_type: int
    other: int


class EstablishmentCounts(_Body):
    cnes: str | None
    name: str | None
    local_assignments: int
    national_assignments: int | None
    situations: SituationCounts | None


class ReceivedAt(_Body):
    local: datetime | None
    national: datetime | None


class OverviewResponse(_Body):
    competencia: str
    run_id: str
    published_at: datetime
    missing_sources: tuple[str, ...]
    professionals: int
    establishments: int
    local_assignments: int
    national_assignments: int | None = Field(description="Null quando o CNES nacional faltou.")
    situations: SituationCounts | None = Field(
        description="Null quando o CNES nacional faltou. Um par de CBO diferente conta uma vez."
    )
    fields: FieldCounts | None = Field(
        description="Vínculos com diferença em cada campo; um vínculo pode contar em mais de um."
    )
    received_at: ReceivedAt = Field(
        description="Instante do último manifesto que esta publicação usou de cada fonte; null se "
        "ausente ou ilegível. Em /sources vale o último envio, que pode ser posterior."
    )
    by_establishment: tuple[EstablishmentCounts, ...]


class OccupationCount(_Body):
    group: OccupationGroup
    assignments: int


class HoursCount(_Body):
    band: HoursBand
    min_hours: int | None
    max_hours: int | None
    assignments: int


class WorkforceResponse(_Body):
    competencia: str
    run_id: str
    published_at: datetime
    professionals: int = Field(description="Pessoas distintas nas duas fontes, como no panorama.")
    local_assignments: int
    occupations: tuple[OccupationCount, ...]
    hours: tuple[HoursCount, ...] = Field(
        description="Limites inclusivos. A soma das faixas é o total de vínculos locais."
    )


class SearchBody(_Body):
    competencia: str = Field(pattern=COMPETENCIA_PATTERN)
    status: Situation | None = None
    field: DifferenceField | None = None
    cnes: str | None = Field(default=None, pattern=r"^[0-9]{7}$")
    occupation: OccupationGroup | None = None
    hours_band: HoursBand | None = None
    q: str | None = Field(default=None, max_length=100, repr=False)
    page: int = Field(default=1, ge=1, le=100_000)
    page_size: int = Field(default=20, ge=1, le=100)


class FieldComparison(_Body):
    attribute: AttributeName
    field: DifferenceField
    local: str | None
    national: str | None
    differs: bool | None = Field(
        description="Null quando só uma fonte tem o vínculo. False também quando só uma das "
        "fontes informou o campo: a publicação não guarda essa ausência."
    )
    difference: int | None = Field(description="Local menos nacional, só em carga horária.")
    withheld: bool = Field(description="Os valores existem, mas não são exibidos.")


class AssignmentItem(_Body):
    id: str
    name: str | None
    cns: str | None = Field(description="Só os 4 últimos dígitos.")
    cnes: str | None
    establishment: str | None
    occupation_local: str | None
    occupation_national: str | None
    hours_local: int | None
    hours_national: int | None
    status: Situation | None = Field(description="Null quando o CNES nacional faltou.")
    differences: tuple[FieldComparison, ...]


class SearchResponse(_Body):
    competencia: str
    run_id: str
    page: int
    page_size: int
    total: int
    counts: SituationCounts | None = Field(
        description="Situações sob todos os filtros, menos o de situação."
    )
    items: tuple[AssignmentItem, ...]


class AssignmentDetail(_Body):
    id: str
    competencia: str
    published_at: datetime
    name: str | None
    cns: str | None = Field(description="Só os 4 últimos dígitos.")
    cnes: str | None
    establishment: str | None
    status: Situation | None = Field(description="Null quando o CNES nacional faltou.")
    fields: tuple[FieldComparison, ...]
    received_at: ReceivedAt = Field(
        description="Instante do último manifesto usado de cada fonte, pelo relógio de quem o "
        "gerou; null se ausente ou ilegível."
    )
