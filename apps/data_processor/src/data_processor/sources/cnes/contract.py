"""Regras de texto comuns às etapas do CNES: nomes e colunas do estabelecimento."""

from __future__ import annotations

from typing import Final

import polars as pl

ESTABLISHMENT_COLUMNS: Final = ("ESTABELECIMENTO", "TIPO_UNIDADE")
NAME_COLUMNS: Final = ("NOME_PROFISSIONAL", "NOME_SOCIAL")


def with_person_names(frame: pl.DataFrame) -> pl.DataFrame:
    """Põe os nomes da pessoa na forma única das duas fontes: NFC, sem espaços nas pontas.

    Returns:
        DataFrame com os nomes legíveis; acento, caixa e nulo ficam como na fonte.
    """
    return frame.with_columns(
        pl.col(NAME_COLUMNS).cast(pl.String).str.strip_chars().str.normalize("NFC")
    )


def with_establishment_columns(frame: pl.DataFrame) -> pl.DataFrame:
    """Garante as duas colunas como texto sem espaços nas pontas.

    Returns:
        DataFrame com as colunas; ausente ou em branco vira nulo.
    """
    return frame.with_columns(
        [
            _text_or_null(name) if name in frame.columns else pl.lit(None, pl.String).alias(name)
            for name in ESTABLISHMENT_COLUMNS
        ]
    )


# A blank local value would otherwise win over a filled national one in the reconcile merge.
def _text_or_null(name: str) -> pl.Expr:
    text = pl.col(name).cast(pl.String).str.strip_chars()
    return pl.when(text.str.len_chars() > 0).then(text).alias(name)
