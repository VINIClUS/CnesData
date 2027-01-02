"""Reconciliações sintéticas de SIA, BPA, SIHD e CNES no schema publicado pelo data_processor."""

from collections.abc import Sequence
from typing import Any

import polars as pl

from apps.central_api.tests.dashboard_support import Published, Stack
from cnes_infra.control_plane_store.dynamodb_adapter import DynamoDBControlPlane
from cnes_infra.object_store import S3ObjectStore

COMPETENCIA = "2026-09"
LAB, CONSULTA, CIRURGIA = "0202010010", "0301010072", "0415010012"
UBS, CENTRO, HOSPITAL = "2269481", "7654321", "2755130"


def _frame(columns: dict[str, Any], rows: Sequence[tuple[Any, ...]]) -> pl.DataFrame:
    return pl.DataFrame(list(rows), schema=columns, orient="row")


def sia(*rows: tuple[Any, ...]) -> pl.DataFrame:
    """Args: rows: (cnes, procedimento, fonte, linhas, quantidade, centavos)."""
    columns = {
        "cnes": pl.String,
        "cod_procedimento": pl.String,
        "fonte": pl.String,
        "linhas": pl.Int64,
        "quantidade": pl.Int64,
        "valor_aprovado_cents": pl.Int64,
    }
    return _frame(columns, rows)


def bpa(*rows: tuple[Any, ...]) -> pl.DataFrame:
    """Args: rows: (cnes, sigtap, cbo, subtipo, linhas, quantidade apresentada)."""
    columns = {
        "cnes": pl.String,
        "sigtap": pl.String,
        "cbo": pl.String,
        "file_subtype": pl.String,
        "linhas": pl.Int64,
        "qtd_apresentada": pl.Int64,
    }
    return _frame(columns, rows)


def sihd(*rows: tuple[Any, ...]) -> pl.DataFrame:
    """Args: rows: (cnes, procedimento, aihs, quantidade, centavos)."""
    columns = {
        "CNES": pl.String,
        "PROCEDIMENTO": pl.String,
        "AIH_IDS": pl.List(pl.String),
        "procedimento_qtd": pl.Int64,
        "valor_centavos": pl.Int64,
    }
    return _frame(columns, rows).with_columns(pl.col("AIH_IDS").list.len().alias("aih_count"))


def cnes(*codes: str | None) -> pl.DataFrame:
    return pl.DataFrame({"CNES": codes, "CPF": ["11122233344"] * len(codes)})


SIA = sia(
    (UBS, LAB, "SIA_APA", 3, 10, 50_000),
    (UBS, CONSULTA, "SIA_BPI", 2, 2, None),
    (UBS, CONSULTA, "SIA_BPIHST", 5, 6, None),
    (CENTRO, CONSULTA, "SIA_BPIHST", 1, 1, None),
)
BPA = bpa(
    (UBS, CONSULTA, "225125", "BPA_I", 3, 3),
    (UBS, CONSULTA, "223505", "BPA_I", 4, 4),
    (None, CONSULTA, "225125", "BPA_I", 1, 2),
    (CENTRO, None, "225125", "BPA_C", 1, 9),
    (CENTRO, CONSULTA, "225125", "BPA_C", 2, 20),
)
SIHD = sihd(
    (HOSPITAL, CIRURGIA, ["M1.1", "M1.2"], 2, 100_001),
    (HOSPITAL, CONSULTA, ["M1.1", "M1.3"], 5, 10_000),
    (CENTRO, CONSULTA, ["M1.3"], 1, 500),
)
CNES = cnes(UBS, UBS, CENTRO, "9999999", None)


def seed_production(control: DynamoDBControlPlane, store: S3ObjectStore, competencia: str) -> None:
    stack = Stack()
    stack.control, stack.store = control, store
    stack.publish(
        Published("trace-sihd-run", competencia, dataset="sihd", frames={"sihd.parquet": SIHD})
    )
