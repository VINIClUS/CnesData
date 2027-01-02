"""Panorama, força de trabalho, busca e detalhe sobre a mesma tabela classificada."""

from __future__ import annotations

import base64
import binascii
import logging
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Final

import polars as pl

from central_api.services.assignment_table import (
    ATTRIBUTES,
    DIVERGENCE_COLUMNS,
    OPTIONAL_COLUMNS,
    RECONCILED_COLUMNS,
    DifferenceField,
    Situation,
    SourceIds,
    classify,
    differs,
    local,
    national,
)
from central_api.services.occupation_groups import (
    HoursBand,
    OccupationGroup,
    fold_term,
    hours_band,
    occupation_group,
)
from central_api.services.serving_access import ServingUnavailable
from cnes_contracts.manifests.raw import SourceType

if TYPE_CHECKING:
    from central_api.services.published_reader import (
        ImmutableCache,
        Publication,
        PublishedReader,
    )

logger = logging.getLogger(__name__)

CNES_DATASET: Final = "cnes"
_RECONCILED_FILE = "cnes.parquet"
_DIVERGENCE_FILE = "cnes_divergences.parquet"
_CACHE_KEY = "assignments"
_MISSING_NATIONAL = "CNES_NACIONAL/CNES_VINCULO"
_CNS_LENGTH = 15
_POSITION_DIGITS = 9
_STRING_VIEW_BYTES = 16


class ComparisonUnavailable(Exception):
    """Filtro de situação ou campo em publicação sem o CNES nacional."""


@dataclass(frozen=True, slots=True)
class Counts:
    professionals: int
    establishments: int
    local_assignments: int
    national_assignments: int | None


@dataclass(frozen=True, slots=True)
class EstablishmentSummary:
    cnes: str | None
    name: str | None
    local_assignments: int
    national_assignments: int | None
    situations: dict[Situation, int] | None


@dataclass(frozen=True, slots=True)
class SearchFilters:
    situation: Situation | None = None
    field: DifferenceField | None = None
    cnes: str | None = None
    occupation: OccupationGroup | None = None
    hours_band: HoursBand | None = None
    term: str | None = None


@dataclass(frozen=True, slots=True)
class SearchPage:
    total: int
    situations: dict[Situation, int] | None
    rows: list[dict[str, Any]]


def assignment_id(run_id: str, position: int) -> str:
    return base64.urlsafe_b64encode(f"{run_id}:{position}".encode()).decode().rstrip("=")


def _position(run_id: str, opaque: str) -> int | None:
    try:
        padded = opaque + "=" * (-len(opaque) % 4)
        found, _, position = base64.b64decode(padded, b"-_", validate=True).decode().rpartition(":")
    except (binascii.Error, ValueError):
        return None
    numeric = position.isascii() and position.isdigit() and len(position) <= _POSITION_DIGITS
    return int(position) if found == run_id and numeric else None


def table_bytes(table: pl.DataFrame) -> int:
    """Returns: Memória da tabela; estimated_size conta o texto, mas não a view de cada célula."""
    strings = sum(dtype == pl.String for dtype in table.dtypes)
    return int(table.estimated_size()) + _STRING_VIEW_BYTES * strings * table.height


def load_assignments(
    reader: PublishedReader, cache: ImmutableCache, publication: Publication
) -> PublishedAssignments:
    """Returns: Vínculos da publicação, classificados uma vez por run e guardados sem CPF.

    Raises: ServingUnavailable: Saída, manifesto normalizado ou origem de linha inválidos.
    """
    run = publication.run

    table = cache.get_or_build(
        (run.tenant_id, run.run_id, _CACHE_KEY),
        lambda: _classified(reader, publication),
        table_bytes,
    )
    return PublishedAssignments(publication, table)


def _classified(reader: PublishedReader, publication: Publication) -> pl.DataFrame:
    sources = _source_ids(reader, publication)
    try:
        return classify(
            reader.read_parquet(
                publication, _RECONCILED_FILE, RECONCILED_COLUMNS, OPTIONAL_COLUMNS
            ),
            reader.read_parquet(publication, _DIVERGENCE_FILE, DIVERGENCE_COLUMNS),
            sources,
        )
    except ValueError as error:
        raise ServingUnavailable("source_manifest_unknown") from error
    except pl.exceptions.PolarsError as error:
        # The polars message can quote cell values, so only its type is kept.
        logger.warning("published_parquet_unreadable error=%s", type(error).__name__)
        raise ServingUnavailable("published_parquet_unreadable") from None


def _source_ids(reader: PublishedReader, publication: Publication) -> SourceIds:
    normalized = {
        output.source_type: output.manifest_id
        for output in reader.manifest(publication).outputs
        if output.layer == "normalized"
    }
    found = normalized.get(SourceType.CNES_LOCAL)
    other = normalized.get(SourceType.CNES_NACIONAL)
    if found is None or (other is None) != _national_missing(publication):
        raise ServingUnavailable("source_manifest_unknown")
    return SourceIds(found, other)


def _national_missing(publication: Publication) -> bool:
    return _MISSING_NATIONAL in publication.run.missing_sources


@dataclass(frozen=True, slots=True)
class PublishedAssignments:
    publication: Publication
    table: pl.DataFrame

    @property
    def compared(self) -> bool:
        return not _national_missing(self.publication)

    def counts(self) -> Counts:
        totals = self.table.select(
            pl.col("person").n_unique(),
            pl.col("cnes").drop_nulls().n_unique(),
            pl.col("in_local", "in_national").sum(),
        ).row(0, named=True)
        return Counts(
            totals["person"],
            totals["cnes"],
            totals["in_local"],
            totals["in_national"] if self.compared else None,
        )

    def situations(self) -> dict[Situation, int] | None:
        return self._situations(self.table)

    def fields(self) -> dict[DifferenceField, int] | None:
        """Returns: Vínculos com diferença em cada campo; um vínculo pode contar em mais de um."""
        if not self.compared:
            return None
        totals = self.table.select(_field_differs(item).sum().alias(item) for item in _FIELDS)
        return {DifferenceField(name): count for name, count in totals.row(0, named=True).items()}

    def establishments(self) -> list[EstablishmentSummary]:
        """Returns: Resumo por CNES, em ordem de código; os sem CNES somam uma linha no fim."""
        grouped = self.table.group_by("cnes").agg(
            pl.when(pl.col("cnes").is_not_null()).then(pl.col("establishment")).first(),
            pl.col("in_local", "in_national").sum(),
            *(_is(item).sum().alias(item) for item in Situation),
        )
        return [
            EstablishmentSummary(
                row["cnes"],
                row["establishment"],
                row["in_local"],
                row["in_national"] if self.compared else None,
                {item: row[item] for item in Situation} if self.compared else None,
            )
            for row in grouped.sort("cnes", nulls_last=True).iter_rows(named=True)
        ]

    def occupations(self) -> dict[OccupationGroup, int]:
        """Returns: Vínculos locais por grupo de ocupação; a soma é o total local."""
        found = self._local_by(occupation_group(pl.col(local("occupation"))))
        return {item: found.get(item, 0) for item in OccupationGroup}

    def hours(self) -> dict[HoursBand, int]:
        """Returns: Vínculos locais por faixa de carga horária; a soma é o total local."""
        found = self._local_by(hours_band(pl.col(local("hours_total"))))
        return {item: found.get(item, 0) for item in HoursBand}

    def search(self, filters: SearchFilters, offset: int, limit: int) -> SearchPage:
        """Returns: Página na ordem estável da tabela e situações sem o filtro de situação.

        Raises: ComparisonUnavailable: Filtro de situação ou campo sem o CNES nacional.
        """
        if not self.compared and (filters.situation or filters.field):
            raise ComparisonUnavailable
        matched = self.table.filter(_predicates(filters))
        selected = matched
        if filters.situation is not None:
            selected = matched.filter(_is(filters.situation))
        rows = selected.slice(offset, limit).to_dicts()
        return SearchPage(selected.height, self._situations(matched), rows)

    def find(self, opaque_id: str) -> dict[str, Any] | None:
        """Returns: Vínculo do id, ou nulo se ele não é desta publicação."""
        position = _position(self.publication.run.run_id, opaque_id)
        if position is None:
            return None
        return next(iter(self.table.filter(pl.col("position") == position).to_dicts()), None)

    def _situations(self, table: pl.DataFrame) -> dict[Situation, int] | None:
        if not self.compared:
            return None
        totals = table.select(_is(item).sum().alias(item) for item in Situation)
        return {Situation(name): count for name, count in totals.row(0, named=True).items()}

    def _local_by(self, group: pl.Expr) -> dict[str, int]:
        grouped = self.table.filter("in_local").group_by(group.alias("group")).len()
        return dict(grouped.iter_rows())


_FIELDS = tuple(DifferenceField)


def _is(situation: Situation) -> pl.Expr:
    return pl.col("situation") == situation.value


def _field_differs(field: DifferenceField) -> pl.Expr:
    return pl.any_horizontal(differs(item.name) for item in ATTRIBUTES if item.group is field)


def _shown(attribute: str) -> pl.Expr:
    # The local side decides even when it is null, or these filters would not match the workforce.
    return pl.when("in_local").then(local(attribute)).otherwise(national(attribute))


def _predicates(filters: SearchFilters) -> list[pl.Expr]:
    predicates = [pl.lit(value=True)]
    if filters.field is not None:
        predicates.append(_field_differs(filters.field))
    if filters.cnes is not None:
        predicates.append(pl.col("cnes") == filters.cnes)
    if filters.occupation is not None:
        predicates.append(occupation_group(_shown("occupation")) == filters.occupation.value)
    if filters.hours_band is not None:
        predicates.append(hours_band(_shown("hours_total")) == filters.hours_band.value)
    term = fold_term(filters.term or "")
    if term:
        predicates.append(_matches(term))
    return predicates


def _matches(term: str) -> pl.Expr:
    options = [
        pl.col("search_name").str.contains(term, literal=True),
        # A partial match here would let the hidden registered name be rebuilt letter by letter.
        *(pl.col(side("sealed_name")) == term for side in (local, national)),
    ]
    code = "".join(char for char in term if char.isalnum()).upper()
    if len(code) == _CNS_LENGTH:
        options.append(pl.col("cns") == code)
    elif code:
        codes = (local("occupation"), national("occupation"), "cnes")
        options.extend(pl.col(name).str.starts_with(code) for name in codes)
    return pl.any_horizontal(item.fill_null(value=False) for item in options)
