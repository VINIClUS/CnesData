"""Contrato HTTP da produção SUS por competência."""

from __future__ import annotations

from datetime import datetime  # noqa: TC003
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field

type ProductionDataset = Literal["sia", "bpa", "sihd", "cnes"]
type ProductionSource = Literal["SIA_APA", "SIA_BPI", "SIA_BPIHST", "BPA_C", "BPA_I", "SIHD"]


class _Body(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid", from_attributes=True)


class SourcePublicationResponse(_Body):
    dataset: ProductionDataset
    run_id: str
    published_at: datetime


class ApprovedValueResponse(_Body):
    cents: int | None
    previous_cents: int | None = Field(
        description="Competência anterior; null se um dos valores falta ou, no total, se as fontes mudam."
    )


class ApprovedValuesResponse(_Body):
    sia: ApprovedValueResponse = Field(
        description="Só APAC; cents null se o SIA publicado não tem linha APAC."
    )
    sihd: ApprovedValueResponse = Field(
        description="Inclui AIH rejeitada: a publicação não traz a situação da AIH."
    )
    total: ApprovedValueResponse = Field(description="Soma das fontes publicadas.")


class ProcedureTotalsResponse(_Body):
    ambulatory: int | None = Field(
        description="Quantidade de SIA e BPA, menos a sobreposição possível do individualizado."
    )
    hospital: int | None


class CoverageResponse(_Body):
    with_production: int | None
    with_production_in_network: int | None
    network_total: int | None = Field(
        description="Estabelecimentos do CNES publicado; null sem publicação do CNES."
    )


class SeriesPointResponse(_Body):
    competencia: str
    sia_cents: int | None
    sihd_cents: int | None


class SourceVolumeResponse(_Body):
    source: ProductionSource
    rows: int | None = Field(description="Linhas recebidas; null no SIHD, que não as publica.")
    quantity: int
    approved_cents: int | None = Field(
        description="null na fonte que não traz valor e em SIA_APA sem linhas."
    )


class GroupVolumeResponse(_Body):
    code: str | None = Field(description="Grupo SIGTAP; null se o código não tem grupo oficial.")
    name: str | None
    ambulatory_quantity: int | None
    ambulatory_approved_cents: int | None = Field(description="null se o grupo não tem APAC.")
    hospital_quantity: int | None
    hospital_approved_cents: int | None


class HospitalAdmissionsResponse(_Body):
    cnes: str | None = Field(description="CNES da linha de procedimento da AIH.")
    admissions: int
    approved_cents: int
    approved_cents_per_admission: int | None


class AdmissionsResponse(_Body):
    total: int = Field(
        description="AIHs distintas, com as rejeitadas; uma AIH pode estar em mais de um hospital."
    )
    approved_cents: int
    approved_cents_per_admission: int | None
    by_hospital: tuple[HospitalAdmissionsResponse, ...]


class PossibleOverlapResponse(_Body):
    received_rows: int = Field(description="Linhas de SIA_BPI, SIA_BPIHST e BPA_I.")
    estimated_canonical_rows: int = Field(description="Mínimo de registros distintos.")
    possible_overlap_rows: int = Field(
        description="Máximo de linhas repetidas; indício, não duplicidade confirmada por linha."
    )


class ProductionResponse(_Body):
    competencia: str
    missing_sources: tuple[ProductionDataset, ...]
    publications: tuple[SourcePublicationResponse, ...]
    approved_value: ApprovedValuesResponse
    procedures: ProcedureTotalsResponse
    coverage: CoverageResponse
    series: tuple[SeriesPointResponse, ...]
    by_source: tuple[SourceVolumeResponse, ...]
    groups: tuple[GroupVolumeResponse, ...]
    admissions: AdmissionsResponse | None
    possible_overlap: PossibleOverlapResponse | None = Field(
        description="null se SIA ou BPA não foi publicado."
    )
