"""Grupos de ocupação por prefixo de CBO, faixas de carga horária e busca sem acento."""

from __future__ import annotations

import unicodedata
from dataclasses import dataclass
from enum import StrEnum
from typing import Final

import polars as pl


class OccupationGroup(StrEnum):
    NURSING_TECHNICIANS = "nursing_technicians"
    NURSES = "nurses"
    HEALTH_AGENTS = "health_agents"
    PHYSICIANS = "physicians"
    DENTISTRY = "dentistry"
    OTHER = "other"


class HoursBand(StrEnum):
    UNDER_20 = "under_20"
    FROM_20 = "from_20"
    FROM_30 = "from_30"
    EXACTLY_40 = "exactly_40"
    OVER_40 = "over_40"
    NOT_INFORMED = "not_informed"


# Prefixes from the CBO 2002 family and occupation tables (MTE, cbo2002-familia.csv and
# cbo2002-ocupacao.csv). 2231* and 5151F1 only exist in the SIGTAP table (tb_ocupacao), and
# 322260 only in docs/data-dictionary-firebird-bigquery.md. The longest prefix wins.
OCCUPATION_PREFIXES: Final = {
    "3222": OccupationGroup.NURSING_TECHNICIANS,
    "2235": OccupationGroup.NURSES,
    "322255": OccupationGroup.HEALTH_AGENTS,
    "322260": OccupationGroup.HEALTH_AGENTS,
    "515105": OccupationGroup.HEALTH_AGENTS,
    "515125": OccupationGroup.HEALTH_AGENTS,
    "515130": OccupationGroup.HEALTH_AGENTS,
    "515140": OccupationGroup.HEALTH_AGENTS,
    "5151F1": OccupationGroup.HEALTH_AGENTS,
    "225": OccupationGroup.PHYSICIANS,
    "2231": OccupationGroup.PHYSICIANS,
    "2232": OccupationGroup.DENTISTRY,
    "3224": OccupationGroup.DENTISTRY,
}


@dataclass(frozen=True, slots=True)
class HoursRange:
    """Limites inclusivos da faixa; nulo é aberto."""

    minimum: int | None
    maximum: int | None


# Values between the labels of the screen stay in the band that starts below them.
HOURS_RANGES: Final = {
    HoursBand.UNDER_20: HoursRange(None, 19),
    HoursBand.FROM_20: HoursRange(20, 29),
    HoursBand.FROM_30: HoursRange(30, 39),
    HoursBand.EXACTLY_40: HoursRange(40, 40),
    HoursBand.OVER_40: HoursRange(41, None),
}


def occupation_group(code: pl.Expr) -> pl.Expr:
    """Returns: Grupo do CBO; código fora do mapa ou nulo fica em other."""
    groups = (
        pl.when(code.str.to_uppercase().str.starts_with(prefix)).then(pl.lit(group.value))
        for prefix, group in sorted(OCCUPATION_PREFIXES.items(), key=lambda item: -len(item[0]))
    )
    return pl.coalesce(*groups, pl.lit(OccupationGroup.OTHER.value))


def hours_band(hours: pl.Expr) -> pl.Expr:
    """Returns: Faixa da carga horária total; nulo fica em not_informed."""
    bands = (
        pl.when(hours <= limits.maximum).then(pl.lit(band.value))
        for band, limits in HOURS_RANGES.items()
        if limits.maximum is not None
    )
    return (
        pl.when(hours.is_null())
        .then(pl.lit(HoursBand.NOT_INFORMED.value))
        .otherwise(pl.coalesce(*bands, pl.lit(HoursBand.OVER_40.value)))
    )


def fold_name(text: pl.Expr) -> pl.Expr:
    """Returns: Texto sem acento, em minúsculas e com espaços simples, sem espaço nas pontas."""
    plain = text.str.normalize("NFKD").str.replace_all(r"\p{M}", "")
    return plain.str.to_lowercase().str.replace_all(r"\s+", " ").str.strip_chars()


def fold_term(text: str) -> str:
    """Returns: Termo de busca na mesma forma de fold_name."""
    plain = unicodedata.normalize("NFKD", text)
    kept = "".join(char for char in plain if not unicodedata.category(char).startswith("M"))
    return " ".join(kept.lower().split())
