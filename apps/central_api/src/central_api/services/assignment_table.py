"""Classificação única dos vínculos publicados, usada por panorama, busca e detalhe."""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum
from typing import Final

import polars as pl

from central_api.services.occupation_groups import fold_name


class AttributeName(StrEnum):
    NAME = "name"
    OCCUPATION = "occupation"
    HOURS_TOTAL = "hours_total"
    HOURS_OUTPATIENT = "hours_outpatient"
    HOURS_HOSPITAL = "hours_hospital"
    HOURS_OTHER = "hours_other"
    BOND_TYPE = "bond_type"
    SUS = "sus"
    SOCIAL_NAME = "social_name"
    SEX = "sex"
    CPF = "cpf"


class Situation(StrEnum):
    MATCH = "match"
    DIFFERENT = "different"
    LOCAL_ONLY = "local_only"
    NATIONAL_ONLY = "national_only"


class DifferenceField(StrEnum):
    WEEKLY_HOURS = "weekly_hours"
    OCCUPATION = "occupation"
    BOND_TYPE = "bond_type"
    OTHER = "other"


@dataclass(frozen=True, slots=True)
class Attribute:
    name: AttributeName
    column: str
    group: DifferenceField
    hours: bool = False


_HOURS = DifferenceField.WEEKLY_HOURS
ATTRIBUTES: Final = (
    Attribute(AttributeName.NAME, "NOME_PROFISSIONAL", DifferenceField.OTHER),
    Attribute(AttributeName.OCCUPATION, "CBO", DifferenceField.OCCUPATION),
    Attribute(AttributeName.HOURS_TOTAL, "CH_TOTAL", _HOURS, hours=True),
    Attribute(
        AttributeName.HOURS_OUTPATIENT, "CH_AMBULATORIAL", DifferenceField.WEEKLY_HOURS, hours=True
    ),
    Attribute(
        AttributeName.HOURS_HOSPITAL, "CH_HOSPITALAR", DifferenceField.WEEKLY_HOURS, hours=True
    ),
    Attribute(AttributeName.HOURS_OTHER, "CH_OUTRAS", _HOURS, hours=True),
    Attribute(AttributeName.BOND_TYPE, "TIPO_VINCULO", DifferenceField.BOND_TYPE),
    Attribute(AttributeName.SUS, "SUS", DifferenceField.OTHER),
    Attribute(AttributeName.SOCIAL_NAME, "NOME_SOCIAL", DifferenceField.OTHER),
    Attribute(AttributeName.SEX, "SEXO", DifferenceField.OTHER),
    Attribute(AttributeName.CPF, "CPF", DifferenceField.OTHER),
)
# The values of these never leave the classification, only the fact that they differ.
WITHHELD: Final = frozenset({AttributeName.SEX, AttributeName.CPF})
DIVERGENCE_COLUMNS: Final = ("natural_key", "field", "national_value")
RECONCILED_COLUMNS: Final = (
    "CNS",
    "CNES",
    "_source_manifest_ids",
    *(item.column for item in ATTRIBUTES),
)
# Publications older than cnes-reconciliation-v2 have no establishment name.
OPTIONAL_COLUMNS: Final = ("ESTABELECIMENTO",)

_KEY = ("identity", "cnes_key")
# The processor keys a missing code as str(None).
_MISSING_CODE = "None"


@dataclass(frozen=True, slots=True)
class SourceIds:
    """Ids dos manifestos normalizados; national é nulo quando a fonte faltou."""

    local: str
    national: str | None


def classify(rows: pl.DataFrame, divergences: pl.DataFrame, sources: SourceIds) -> pl.DataFrame:
    """Args: rows: cnes.parquet na ordem publicada; divergences: cnes_divergences.parquet.
    Returns: Um registro por vínculo, em ordem estável, sem CPF; situação nula sem o nacional.
    Raises: ValueError: source_manifest_unknown se uma linha não vem de nenhuma das fontes.
    """
    sided = _pair_occupations(_sides(_with_presence(rows, sources), _national_values(divergences)))
    compared = sided.with_columns(_differs(item) for item in ATTRIBUTES)
    return _present(compared, sources.national is not None)


def local(attribute: str) -> str:
    return f"{attribute}_local"


def national(attribute: str) -> str:
    return f"{attribute}_national"


def differs(attribute: str) -> str:
    return f"{attribute}_differs"


def _blank_to_null(column: pl.Expr) -> pl.Expr:
    return pl.when(column.str.strip_chars().str.len_chars() > 0).then(column)


def _with_presence(rows: pl.DataFrame, sources: SourceIds) -> pl.DataFrame:
    ids = pl.col("_source_manifest_ids").list
    frame = rows.with_row_index("position").with_columns(
        # Same rule as the processor identity: an empty CNS falls back to the CPF.
        pl.coalesce(
            pl.when(pl.col("CNS") != "").then(pl.col("CNS")),
            pl.when(pl.col("CPF") != "").then(pl.col("CPF")),
            pl.lit(""),
        ).alias("identity"),
        pl.col("CNES").fill_null(_MISSING_CODE).alias("cnes_key"),
        pl.col("CBO").fill_null(_MISSING_CODE).alias("cbo_key"),
        _blank_to_null(pl.col("CNES")).alias("cnes"),
        ids.contains(sources.local).alias("in_local"),
        (pl.lit(False) if sources.national is None else ids.contains(sources.national)).alias(
            "in_national"
        ),
        _establishment_name(),
    )
    if not frame.select((pl.col("in_local") | pl.col("in_national")).all()).item():
        raise ValueError("source_manifest_unknown")
    return frame


def _establishment_name() -> pl.Expr:
    name = _blank_to_null(pl.col("ESTABELECIMENTO")).str.strip_chars()
    shared = name.drop_nulls().first().over("CNES")
    return (
        pl.when(_blank_to_null(pl.col("CNES")).is_null())
        .then(name)
        .otherwise(shared)
        .alias("establishment")
    )


def _national_values(divergences: pl.DataFrame) -> pl.DataFrame:
    key = pl.col("natural_key").struct
    return (
        divergences.select(
            key.field("identity"),
            key.field("CNES").alias("cnes_key"),
            key.field("CBO").alias("cbo_key"),
            "field",
            "national_value",
        )
        .group_by(*_KEY, "cbo_key")
        .agg(
            pl.col("national_value")
            .filter(pl.col("field") == item.column)
            .first()
            .alias(f"divergent_{item.name}")
            for item in ATTRIBUTES
        )
    )


def _sides(frame: pl.DataFrame, national_values: pl.DataFrame) -> pl.DataFrame:
    joined = frame.join(national_values, on=[*_KEY, "cbo_key"], how="left")
    merged = {item.name: pl.col(item.column).cast(pl.String) for item in ATTRIBUTES}
    return joined.select(
        "position",
        *_KEY,
        "cnes",
        "CNS",
        "establishment",
        "in_local",
        "in_national",
        *(pl.when("in_local").then(value).alias(local(name)) for name, value in merged.items()),
        *(
            pl.when("in_national")
            .then(pl.coalesce(f"divergent_{name}", value))
            .alias(national(name))
            for name, value in merged.items()
        ),
    )


def _pair_occupations(frame: pl.DataFrame) -> pl.DataFrame:
    """Junta só-local e só-nacional da mesma pessoa e CNES quando o par é único."""
    # Without the person, the establishment or the occupation there is no evidence of a pair.
    known = (
        (pl.col("identity") != "")
        & pl.col("cnes").is_not_null()
        & pl.coalesce(
            _blank_to_null(pl.col(local("occupation"))),
            _blank_to_null(pl.col(national("occupation"))),
        ).is_not_null()
    )
    local_only = known & pl.col("in_local") & ~pl.col("in_national")
    national_only = known & pl.col("in_national") & ~pl.col("in_local")
    paired = (local_only.sum().over(_KEY) == 1) & (national_only.sum().over(_KEY) == 1)
    marked = frame.with_columns((paired & local_only).alias("half"))
    other_half = frame.filter(paired & national_only).select(
        *_KEY,
        pl.lit(True).alias("half"),
        *(pl.col(national(item.name)).alias(f"pair_{item.name}") for item in ATTRIBUTES),
    )
    joined = marked.filter(~(paired & national_only)).join(
        other_half, on=[*_KEY, "half"], how="left"
    )
    return joined.with_columns(
        (pl.col("in_national") | pl.col("half")).alias("in_national"),
        *(
            pl.coalesce(national(item.name), f"pair_{item.name}").alias(national(item.name))
            for item in ATTRIBUTES
        ),
    )


def _differs(item: Attribute) -> pl.Expr:
    # Same rule as the processor: a value missing in one source is not a divergence.
    unequal = pl.col(local(item.name)) != pl.col(national(item.name))
    return unequal.fill_null(value=False).alias(differs(item.name))


def _situation(*, compared: bool) -> pl.Expr:
    if not compared:
        return pl.lit(None, pl.String).alias("situation")
    both = pl.col("in_local") & pl.col("in_national")
    different = pl.any_horizontal(differs(item.name) for item in ATTRIBUTES)
    return (
        pl.when(both & different)
        .then(pl.lit(Situation.DIFFERENT.value))
        .when(both)
        .then(pl.lit(Situation.MATCH.value))
        .when("in_local")
        .then(pl.lit(Situation.LOCAL_ONLY.value))
        .otherwise(pl.lit(Situation.NATIONAL_ONLY.value))
        .alias("situation")
    )


def _with_person_social_name(frame: pl.DataFrame) -> pl.DataFrame:
    """Leva o nome social a todas as linhas ligadas pela mesma identidade ou pelo mesmo CPF."""
    own = [_blank_to_null(pl.col(side("social_name"))) for side in (local, national)]
    # A source without the CNS gives the same person another identity, but the same CPF.
    keys = {
        "key_identity": _document(pl.col("identity")),
        "key_cpf": _document(pl.coalesce(local("cpf"), national("cpf"))),
    }
    name = pl.col("person_social_name")
    spread = frame.with_columns(pl.coalesce(*own).alias("person_social_name"), **keys)
    missing = spread.height + 1
    while (left := spread["person_social_name"].null_count()) < missing:
        missing = left
        for key in keys:
            shared = name.drop_nulls().first().over(key)
            spread = spread.with_columns(
                pl.coalesce(name, pl.when(pl.col(key).is_not_null()).then(shared)).alias(
                    "person_social_name"
                )
            )
    return spread


def _document(number: pl.Expr) -> pl.Expr:
    # A filler such as 00000000000 is shared by different people.
    filled = number.str.strip_chars(number.str.head(1)).str.len_chars() > 0
    return pl.when(filled).then(number)


def _present(frame: pl.DataFrame, compared: bool) -> pl.DataFrame:
    names = [_blank_to_null(pl.col(side("name"))) for side in (local, national)]
    frame = _with_person_social_name(frame)
    social = pl.col("person_social_name")
    sealed = social.is_not_null()
    visible = [item for item in ATTRIBUTES if item.name not in WITHHELD]
    shown = pl.coalesce(social, *names).str.strip_chars().str.normalize("NFC")
    return frame.select(
        "position",
        pl.col("identity").rank("dense").alias("person"),
        pl.col("CNS").alias("cns"),
        shown.alias("name"),
        sealed.alias("has_social_name"),
        pl.when(sealed)
        .then(fold_name(social))
        .otherwise(pl.concat_str(*map(fold_name, names), separator="\n", ignore_nulls=True))
        .alias("search_name"),
        *(
            pl.when(sealed).then(fold_name(name)).alias(side("sealed_name"))
            for name, side in zip(names, (local, national), strict=True)
        ),
        "cnes",
        "establishment",
        "in_local",
        "in_national",
        _situation(compared=compared),
        *(
            pl.col(side(item.name)).cast(pl.Int64 if item.hours else pl.String)
            for item in visible
            for side in (local, national)
        ),
        *(differs(item.name) for item in ATTRIBUTES),
    ).sort(fold_name(pl.col("name")), "cnes", local("occupation"), "position", nulls_last=True)
