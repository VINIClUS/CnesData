"""Produção SUS de uma competência sobre as reconciliações publicadas de SIA, BPA e SIHD."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from typing import TYPE_CHECKING, Final

import polars as pl

from central_api.services.procedure_groups import PROCEDURE_GROUPS
from central_api.services.run_history import READ_WORKERS

if TYPE_CHECKING:
    from datetime import datetime

    from central_api.services.published_reader import Publication, PublishedReader

type PublicationKey = tuple[str, str]
type Frames = dict[str, pl.DataFrame]

SERIES_LENGTH: Final = 6
_FILES: Final = {
    "sia": (
        "sia.parquet",
        ("cnes", "cod_procedimento", "fonte", "linhas", "quantidade", "valor_aprovado_cents"),
    ),
    "bpa": ("bpa.parquet", ("cnes", "sigtap", "file_subtype", "linhas", "qtd_apresentada")),
    "sihd": (
        "sihd.parquet",
        ("CNES", "PROCEDIMENTO", "AIH_IDS", "procedimento_qtd", "valor_centavos"),
    ),
    "cnes": ("cnes.parquet", ("CNES",)),
}
_VALUE_COLUMNS: Final = {"sia": "valor_aprovado_cents", "sihd": "valor_centavos"}
_PRODUCTION: Final = ("sia", "bpa", "sihd")
_AMBULATORY_FACTS: Final = {
    "cnes": pl.String,
    "procedure": pl.String,
    "source": pl.String,
    "rows": pl.Int64,
    "quantity": pl.Int64,
    "cents": pl.Int64,
}
_AMBULATORY_SOURCES: Final = {
    "sia": ("SIA_APA", "SIA_BPI", "SIA_BPIHST"),
    "bpa": ("BPA_C", "BPA_I"),
}
_VALUED_SOURCE: Final = "SIA_APA"
# The same individual record passes through the three: typed in BPA-Mag (BPA_I), imported into
# SIASUS (S_BPI) and moved to S_BPIHST when the competence closes.
_INDIVIDUAL_COPIES: Final = ("BPA_I", "SIA_BPI", "SIA_BPIHST")
_SIGTAP_CODE: Final = r"^[0-9]{10}$"


@dataclass(frozen=True, slots=True)
class SourcePublication:
    dataset: str
    run_id: str
    published_at: datetime


@dataclass(frozen=True, slots=True)
class ApprovedValue:
    cents: int | None
    previous_cents: int | None


@dataclass(frozen=True, slots=True)
class ApprovedValues:
    sia: ApprovedValue
    sihd: ApprovedValue
    total: ApprovedValue


@dataclass(frozen=True, slots=True)
class ProcedureTotals:
    ambulatory: int | None
    hospital: int | None


@dataclass(frozen=True, slots=True)
class Coverage:
    with_production: int | None
    with_production_in_network: int | None
    network_total: int | None


@dataclass(frozen=True, slots=True)
class SeriesPoint:
    competencia: str
    sia_cents: int | None
    sihd_cents: int | None


@dataclass(frozen=True, slots=True)
class SourceVolume:
    source: str
    rows: int | None
    quantity: int
    approved_cents: int | None


@dataclass(frozen=True, slots=True)
class GroupVolume:
    code: str | None
    name: str | None
    ambulatory_quantity: int | None
    ambulatory_approved_cents: int | None
    hospital_quantity: int | None
    hospital_approved_cents: int | None


@dataclass(frozen=True, slots=True)
class HospitalAdmissions:
    cnes: str | None
    admissions: int
    approved_cents: int
    approved_cents_per_admission: int | None


@dataclass(frozen=True, slots=True)
class Admissions:
    total: int
    approved_cents: int
    approved_cents_per_admission: int | None
    by_hospital: tuple[HospitalAdmissions, ...]


@dataclass(frozen=True, slots=True)
class PossibleOverlap:
    received_rows: int
    estimated_canonical_rows: int
    possible_overlap_rows: int


@dataclass(frozen=True, slots=True)
class Production:
    competencia: str
    missing_sources: tuple[str, ...]
    publications: tuple[SourcePublication, ...]
    approved_value: ApprovedValues
    procedures: ProcedureTotals
    coverage: Coverage
    series: tuple[SeriesPoint, ...]
    by_source: tuple[SourceVolume, ...]
    groups: tuple[GroupVolume, ...]
    admissions: Admissions | None
    possible_overlap: PossibleOverlap | None


def competence_series(competencia: str) -> tuple[str, ...]:
    """Returns: As seis competências que terminam na pedida, da mais antiga em diante."""
    last = int(competencia[:4]) * 12 + int(competencia[5:]) - 1
    months = range(last - SERIES_LENGTH + 1, last + 1)
    return tuple(f"{month // 12:04d}-{month % 12 + 1:02d}" for month in months)


def production_keys(competencia: str) -> frozenset[PublicationKey]:
    """Returns: Pares (dataset, competência) lidos: valores da série e fontes da pedida."""
    series = {
        (dataset, month) for dataset in _VALUE_COLUMNS for month in competence_series(competencia)
    }
    return frozenset(series | {(dataset, competencia) for dataset in _FILES})


def load_production(
    reader: PublishedReader, competencia: str, published: dict[PublicationKey, Publication]
) -> Production:
    """Args: published: Publicações vigentes de production_keys que a retenção permite ler.
    Returns: Produção da competência; fonte sem publicação fica nula, sem afetar as demais.
    Raises: ServingUnavailable: Publicação com manifesto ou arquivo inválido.
    """

    def read(key: PublicationKey) -> pl.DataFrame:
        filename, columns = _FILES[key[0]]
        wanted = columns if key[1] == competencia else (_VALUE_COLUMNS[key[0]],)
        return reader.read_parquet(published[key], filename, wanted)

    with ThreadPoolExecutor(READ_WORKERS) as pool:
        frames = dict(zip(published, pool.map(read, published), strict=True))
    current = {dataset: frame for (dataset, month), frame in frames.items() if month == competencia}
    series = tuple(_series_point(month, frames) for month in competence_series(competencia))
    facts = _ambulatory_facts(current)
    return Production(
        competencia=competencia,
        missing_sources=tuple(dataset for dataset in _FILES if dataset not in current),
        publications=tuple(
            SourcePublication(dataset, found.run.run_id, found.published_at)
            for dataset in _FILES
            if (found := published.get((dataset, competencia))) is not None
        ),
        approved_value=_approved_values(series),
        procedures=_procedures(facts, current),
        coverage=_coverage(current),
        series=series,
        by_source=_by_source(facts, current),
        groups=_groups(facts, current),
        admissions=_admissions(current.get("sihd")),
        possible_overlap=_possible_overlap(facts, current),
    )


def _series_point(month: str, frames: dict[PublicationKey, pl.DataFrame]) -> SeriesPoint:
    def cents(dataset: str) -> int | None:
        frame = frames.get((dataset, month))
        if frame is None:
            return None
        values = frame[_VALUE_COLUMNS[dataset]]
        return _apac_cents(values) if dataset == "sia" else int(values.sum())

    return SeriesPoint(month, cents("sia"), cents("sihd"))


def _apac_cents(values: pl.Series) -> int | None:
    # S_PRD is emptied when the competence closes, so no APAC row means unknown, not zero.
    return int(values.sum()) if values.count() else None


def _approved_values(series: tuple[SeriesPoint, ...]) -> ApprovedValues:
    previous, current = series[-2:]
    return ApprovedValues(
        sia=_approved(current.sia_cents, previous.sia_cents),
        sihd=_approved(current.sihd_cents, previous.sihd_cents),
        total=_approved_total(current, previous),
    )


def _approved(cents: int | None, previous: int | None) -> ApprovedValue:
    return ApprovedValue(cents, None if cents is None else previous)


def _approved_total(current: SeriesPoint, previous: SeriesPoint) -> ApprovedValue:
    now = (current.sia_cents, current.sihd_cents)
    before = (previous.sia_cents, previous.sihd_cents)
    # A total over other sources would turn a missing source into a rise or a fall.
    comparable = [value is None for value in now] == [value is None for value in before]
    return _approved(_known_sum(now), _known_sum(before) if comparable else None)


def _known_sum(values: tuple[int | None, ...]) -> int | None:
    known = [value for value in values if value is not None]
    return sum(known) if known else None


def _ambulatory_facts(current: Frames) -> pl.DataFrame:
    parts = [pl.DataFrame(schema=_AMBULATORY_FACTS)]
    if (sia := current.get("sia")) is not None:
        parts.append(
            sia.select(
                "cnes",
                pl.col("cod_procedimento").alias("procedure"),
                pl.col("fonte").alias("source"),
                pl.col("linhas").alias("rows"),
                pl.col("quantidade").alias("quantity"),
                pl.col("valor_aprovado_cents").alias("cents"),
            )
        )
    if (bpa := current.get("bpa")) is not None:
        parts.append(
            bpa.select(
                "cnes",
                pl.col("sigtap").alias("procedure"),
                pl.col("file_subtype").alias("source"),
                pl.col("linhas").alias("rows"),
                pl.col("qtd_apresentada").alias("quantity"),
                pl.lit(None, pl.Int64).alias("cents"),
            )
        )
    return pl.concat(parts)


def _without_copies(facts: pl.DataFrame) -> pl.DataFrame:
    """Uma linha por estabelecimento e procedimento, com a maior das cópias do individualizado."""
    copied = pl.col("source").is_in(_INDIVIDUAL_COPIES)
    amounts = ("rows", "quantity")
    copies = (
        facts.filter(copied)
        .group_by("cnes", "procedure", "source")
        .agg(pl.col(amounts).sum())
        .group_by("cnes", "procedure")
        .agg(pl.col(amounts).max())
    )
    others = facts.filter(~copied).select("cnes", "procedure", *amounts)
    return pl.concat([copies, others])


def _procedures(facts: pl.DataFrame, current: Frames) -> ProcedureTotals:
    sihd = current.get("sihd")
    return ProcedureTotals(
        ambulatory=int(_without_copies(facts)["quantity"].sum()) if _ambulatory(current) else None,
        hospital=None if sihd is None else int(sihd["procedimento_qtd"].sum()),
    )


def _ambulatory(current: Frames) -> bool:
    return "sia" in current or "bpa" in current


def _by_source(facts: pl.DataFrame, current: Frames) -> tuple[SourceVolume, ...]:
    volumes: list[SourceVolume] = []
    for dataset, sources in _AMBULATORY_SOURCES.items():
        for source in sources if dataset in current else ():
            found = facts.filter(pl.col("source") == source)
            cents = _apac_cents(found["cents"]) if source == _VALUED_SOURCE else None
            rows, quantity = int(found["rows"].sum()), int(found["quantity"].sum())
            volumes.append(SourceVolume(source, rows, quantity, cents))
    if (sihd := current.get("sihd")) is not None:
        quantity, cents = sihd["procedimento_qtd"].sum(), sihd["valor_centavos"].sum()
        volumes.append(SourceVolume("SIHD", None, int(quantity), int(cents)))
    return tuple(volumes)


def _coverage(current: Frames) -> Coverage:
    codes = [
        current[dataset].select(pl.col("CNES" if dataset == "sihd" else "cnes").alias("cnes"))
        for dataset in _PRODUCTION
        if dataset in current
    ]
    producing = set(pl.concat(codes)["cnes"].drop_nulls()) if codes else None
    registry = current.get("cnes")
    network = None if registry is None else set(registry["CNES"].drop_nulls())
    shared = None if producing is None or network is None else producing & network
    return Coverage(
        with_production=None if producing is None else len(producing),
        with_production_in_network=None if shared is None else len(shared),
        network_total=None if network is None else len(network),
    )


def _group_code(column: str) -> pl.Expr:
    prefix = pl.col(column).str.slice(0, 2)
    official = pl.col(column).str.contains(_SIGTAP_CODE) & prefix.is_in(list(PROCEDURE_GROUPS))
    return pl.when(official).then(prefix).alias("code")


def _groups(facts: pl.DataFrame, current: Frames) -> tuple[GroupVolume, ...]:
    code = _group_code("procedure")
    parts = [
        _without_copies(facts).select(code, pl.col("quantity").alias("ambulatory_quantity")),
        facts.select(code, pl.col("cents").alias("ambulatory_approved_cents")),
    ]
    if (sihd := current.get("sihd")) is not None:
        parts.append(
            sihd.select(
                _group_code("PROCEDIMENTO"),
                pl.col("procedimento_qtd").alias("hospital_quantity"),
                pl.col("valor_centavos").alias("hospital_approved_cents"),
            )
        )
    available = {
        "ambulatory_quantity": _ambulatory(current),
        "hospital_quantity": "sihd" in current,
        "hospital_approved_cents": "sihd" in current,
    }
    measures = [name for name, present in available.items() if present]
    absent = [name for name, present in available.items() if not present]
    valued = pl.col("ambulatory_approved_cents")
    totals = (
        pl.concat(parts, how="diagonal")
        .group_by("code")
        .agg(
            pl.col(measures).sum(),
            pl.when(valued.count() > 0).then(valued.sum()).alias("ambulatory_approved_cents"),
        )
        .with_columns(pl.lit(None, pl.Int64).alias(name) for name in absent)
        .sort("code", nulls_last=True)
    )
    return tuple(
        GroupVolume(name=PROCEDURE_GROUPS.get(row["code"]), **row)
        for row in totals.iter_rows(named=True)
    )


def _per_admission(cents: int, admissions: int) -> int | None:
    return (2 * cents + admissions) // (2 * admissions) if admissions else None


def _admissions(sihd: pl.DataFrame | None) -> Admissions | None:
    if sihd is None:
        return None
    # aih_count cannot be added up: one AIH has a row per procedure.
    counted = sihd.select("CNES", pl.col("AIH_IDS").alias("aih")).explode("aih").drop_nulls("aih")
    by_cnes = (
        sihd.group_by("CNES")
        .agg(pl.col("valor_centavos").sum().alias("cents"))
        .join(
            counted.group_by("CNES").agg(pl.col("aih").n_unique().alias("admissions")),
            on="CNES",
            how="left",
            nulls_equal=True,
        )
        .with_columns(pl.col("admissions").fill_null(0))
        .sort(["cents", "CNES"], descending=[True, False], nulls_last=True)
    )
    total, cents = counted["aih"].n_unique(), int(sihd["valor_centavos"].sum())
    return Admissions(
        total=total,
        approved_cents=cents,
        approved_cents_per_admission=_per_admission(cents, total),
        by_hospital=tuple(
            HospitalAdmissions(cnes, count, value, _per_admission(value, count))
            for cnes, value, count in by_cnes.iter_rows()
        ),
    )


def _possible_overlap(facts: pl.DataFrame, current: Frames) -> PossibleOverlap | None:
    if "sia" not in current or "bpa" not in current:
        return None
    individual = facts.filter(pl.col("source").is_in(_INDIVIDUAL_COPIES))
    received = int(individual["rows"].sum())
    estimated = int(_without_copies(individual)["rows"].sum())
    return PossibleOverlap(received, estimated, received - estimated)
