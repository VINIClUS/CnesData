"""Nome e tipo do estabelecimento do raw CNES até o reconciliado (schema v2)."""

from __future__ import annotations

from datetime import UTC, datetime
from hashlib import sha256
from io import BytesIO
from typing import TYPE_CHECKING

import polars as pl
import pytest

from cnes_contracts.manifests.outputs import OutputManifest
from cnes_contracts.manifests.processing import (
    MaterializeRequest,
    NormalizeRequest,
    ReconcileRequest,
)
from cnes_contracts.manifests.raw import RawManifest, SnapshotMode, SourceType
from cnes_contracts.manifests.validation import manifest_sha256
from cnes_domain.kernel.types import TenantId
from data_processor.sources.cnes import (
    materialize_cnes,
    normalize_cnes_local,
    normalize_cnes_nacional,
    reconcile_cnes,
)
from scripts.memory_object_store import InMemoryObjectStore

if TYPE_CHECKING:
    from cnes_contracts.manifests.processing import ReconcileResult

_TENANT = TenantId("354130")
_COMPETENCIA = "2026-01"
_NOW = datetime(2026, 1, 15, 12, tzinfo=UTC)
_COLUNAS = ["ESTABELECIMENTO", "TIPO_UNIDADE"]
_GOLD_KEY = f"reconciliation/{_TENANT}/{_COMPETENCIA}/run/cnes.parquet"
_DIVERGENCE_KEY = f"reconciliation/{_TENANT}/{_COMPETENCIA}/run/cnes_divergences.parquet"
_SCHEMA = {
    **dict.fromkeys(
        (
            "CPF",
            "CNS",
            "NOME_PROFISSIONAL",
            "NOME_SOCIAL",
            "SEXO",
            "CBO",
            "CNES",
            "TIPO_VINCULO",
            "SUS",
        ),
        pl.String,
    ),
    **dict.fromkeys(("CH_TOTAL", "CH_AMBULATORIAL", "CH_OUTRAS", "CH_HOSPITALAR"), pl.Int64),
    **dict.fromkeys((*_COLUNAS, "FONTE", "_op"), pl.String),
}


def _row(cpf: str = "90000000001", fonte: str = "LOCAL", /, **extra: object) -> dict[str, object]:
    return {
        "CPF": cpf,
        "CNS": None,
        "NOME_PROFISSIONAL": "PROFISSIONAL TESTE 001",
        "NOME_SOCIAL": None,
        "SEXO": "F",
        "CBO": "225125",
        "CNES": "1234567",
        "TIPO_VINCULO": "010101",
        "SUS": "S",
        "CH_TOTAL": 40,
        "CH_AMBULATORIAL": 40,
        "CH_OUTRAS": 0,
        "CH_HOSPITALAR": 0,
        "FONTE": fonte,
        **extra,
    }


def _unidade(nome: str | None, tipo: str | None) -> dict[str, object]:
    return {"ESTABELECIMENTO": nome, "TIPO_UNIDADE": tipo}


def _put(store: InMemoryObjectStore, key: str, rows: list[dict[str, object]]) -> str:
    output = BytesIO()
    schema = {name: _SCHEMA.get(name, pl.String) for name in rows[0]}
    pl.DataFrame(rows, schema=schema).write_parquet(output)
    digest = sha256(output.getvalue()).hexdigest()
    store.put(key, BytesIO(output.getvalue()), digest)
    return digest


def _read(store: InMemoryObjectStore, key: str) -> pl.DataFrame:
    with store.open(key) as handle:
        return pl.read_parquet(handle)


def _raw(
    store: InMemoryObjectStore,
    rows: list[dict[str, object]],
    source: SourceType = SourceType.CNES_LOCAL,
    previous: RawManifest | None = None,
) -> RawManifest:
    sequence = 1 if previous is None else previous.sequence + 1
    key = f"raw/{_TENANT}/{source.value}/{_COMPETENCIA}/snapshot-{sequence}/data.parquet"
    return RawManifest(
        manifest_version=1,
        manifest_id=f"{source.value}-{sequence}",
        tenant_id=_TENANT,
        source_type=source,
        file_subtype="CNES_VINCULO",
        competencia=_COMPETENCIA,
        agent_id="agent-1",
        agent_version="1",
        schema_version="1",
        snapshot_mode=SnapshotMode.FULL if previous is None else SnapshotMode.DELTA,
        snapshot_id=f"snapshot-{sequence}",
        base_snapshot_id=None if previous is None else "snapshot-1",
        sequence=sequence,
        previous_manifest_sha256=None if previous is None else manifest_sha256(previous),
        object_sha256=_put(store, key, rows),
        row_count=len(rows),
        size_bytes=1,
        object_key=key,
        created_at=_NOW,
    )


def _normalize(store: InMemoryObjectStore, *chain: RawManifest) -> OutputManifest:
    source = chain[0].source_type
    request = NormalizeRequest(
        tenant_id=_TENANT,
        run_id="run",
        unit_id=f"unit-{source.value}",
        attempt=1,
        source_type=source,
        raw_manifests=chain,
        target_keys=(f"normalized/{_TENANT}/{source.value}/{_COMPETENCIA}/run/cnes.parquet",),
        normalized_at=_NOW,
    )
    stage = normalize_cnes_local if source is SourceType.CNES_LOCAL else normalize_cnes_nacional
    return stage(request, store).manifests[0]


def _normalizado(store: InMemoryObjectStore, *chain: RawManifest) -> pl.DataFrame:
    return _read(store, _normalize(store, *chain).object_key)


def _normalized_v1(store: InMemoryObjectStore, source: SourceType) -> OutputManifest:
    key = f"normalized/{_TENANT}/{source.value}/{_COMPETENCIA}/run/cnes.parquet"
    return OutputManifest(
        manifest_version=1,
        manifest_id=f"normalized-v1-{source.value}",
        tenant_id=_TENANT,
        layer="normalized",
        source_type=source,
        competencia=_COMPETENCIA,
        run_id="run",
        unit_id=f"unit-{source.value}",
        attempt=1,
        schema_version="cnes-normalized-v1",
        object_key=key,
        object_sha256=_put(store, key, [_row()]),
        row_count=1,
        created_at=_NOW,
    )


def _reconcile(store: InMemoryObjectStore, *manifests: OutputManifest) -> ReconcileResult:
    request = ReconcileRequest(
        tenant_id=_TENANT,
        competencia=_COMPETENCIA,
        run_id="run",
        unit_id="unit-r",
        attempt=1,
        normalized_manifests=manifests,
        reconciliation_key=_GOLD_KEY,
        divergence_key=_DIVERGENCE_KEY,
        reconciled_at=_NOW,
    )
    return reconcile_cnes(request, store)


def _reconciliado(
    local: dict[str, object], nacional: dict[str, object]
) -> tuple[pl.DataFrame, pl.DataFrame, ReconcileResult]:
    store = InMemoryObjectStore()
    manifests = (
        _normalize(store, _raw(store, [local])),
        _normalize(store, _raw(store, [nacional], SourceType.CNES_NACIONAL)),
    )
    result = _reconcile(store, *manifests)
    return _read(store, _GOLD_KEY), _read(store, _DIVERGENCE_KEY), result


@pytest.mark.parametrize("source", [SourceType.CNES_LOCAL, SourceType.CNES_NACIONAL])
def test_raw_sem_as_colunas_normaliza_com_nulos(source: SourceType) -> None:
    store = InMemoryObjectStore()

    frame = _normalizado(store, _raw(store, [_row()], source))

    assert frame.select(_COLUNAS).rows() == [(None, None)]
    assert [frame.schema[name] for name in _COLUNAS] == [pl.String, pl.String]


@pytest.mark.parametrize("source", [SourceType.CNES_LOCAL, SourceType.CNES_NACIONAL])
def test_raw_com_as_colunas_chega_ao_normalizado_v2(source: SourceType) -> None:
    store = InMemoryObjectStore()
    raw = _raw(store, [_row(**_unidade("UBS TESTE", "02"))], source)

    manifest = _normalize(store, raw)

    assert _read(store, manifest.object_key).select(_COLUNAS).rows() == [("UBS TESTE", "02")]
    assert manifest.schema_version == "cnes-normalized-v2"


def test_nacional_com_so_uma_das_colunas_preenche_a_outra_com_nulo() -> None:
    store = InMemoryObjectStore()
    raw = _raw(store, [_row(ESTABELECIMENTO="UBS TESTE")], SourceType.CNES_NACIONAL)

    assert _normalizado(store, raw).select(_COLUNAS).rows() == [("UBS TESTE", None)]


def test_nacional_sem_coluna_obrigatoria_continua_falhando() -> None:
    store = InMemoryObjectStore()
    row = _row()
    del row["CH_TOTAL"]

    with pytest.raises(pl.exceptions.ColumnNotFoundError, match="CH_TOTAL"):
        _normalize(store, _raw(store, [row], SourceType.CNES_NACIONAL))


def test_full_sem_as_colunas_aceita_delta_com_elas() -> None:
    store = InMemoryObjectStore()
    full = _raw(store, [_row("90000000001"), _row("90000000002")])
    unidade = _unidade("UBS TESTE", "02")
    delta = [
        _row("90000000002", **unidade, _op="U"),
        _row("90000000003", **unidade, _op="I"),
    ]

    frame = _normalizado(store, full, _raw(store, delta, previous=full))

    assert frame.select("CPF", *_COLUNAS).rows() == [
        ("90000000001", None, None),
        ("90000000002", "UBS TESTE", "02"),
        ("90000000003", "UBS TESTE", "02"),
    ]


def test_full_com_as_colunas_aceita_delta_sem_elas() -> None:
    store = InMemoryObjectStore()
    unidade = _unidade("UBS TESTE", "02")
    full = _raw(store, [_row("90000000001", **unidade), _row("90000000002", **unidade)])
    delta = _raw(store, [_row("90000000002", _op="U")], previous=full)

    frame = _normalizado(store, full, delta)

    assert frame.select(_COLUNAS).rows() == [("UBS TESTE", "02"), (None, None)]


@pytest.mark.parametrize("source", [SourceType.CNES_LOCAL, SourceType.CNES_NACIONAL])
def test_espacos_sao_removidos_e_valor_em_branco_vira_nulo(source: SourceType) -> None:
    store = InMemoryObjectStore()
    rows = [
        _row("90000000001", **_unidade(" UBS  TESTE ", " 2 ")),
        _row("90000000002", **_unidade("   ", "")),
    ]

    frame = _normalizado(store, _raw(store, rows, source))

    assert frame.select(_COLUNAS).rows() == [("UBS  TESTE", "2"), (None, None)]


def test_local_vence_sem_virar_divergencia() -> None:
    gold, divergences, result = _reconciliado(
        _row(**_unidade("UBS LOCAL", "02")),
        _row("90000000001", "NACIONAL", **_unidade("UBS NACIONAL", "01")),
    )

    assert gold.select(_COLUNAS).rows() == [("UBS LOCAL", "02")]
    assert divergences.height == 0
    assert result.kpis["conflict_count"] == 0
    assert result.kpis["match_count"] == 1


@pytest.mark.parametrize("local", [{}, _unidade(None, None), _unidade(" ", "")])
def test_valor_nacional_completa_local_sem_valor(local: dict[str, object]) -> None:
    gold, _, _ = _reconciliado(
        _row(**local), _row("90000000001", "NACIONAL", **_unidade("UBS NACIONAL", "01"))
    )

    assert gold.select(_COLUNAS).rows() == [("UBS NACIONAL", "01")]


@pytest.mark.parametrize(
    ("nacional", "esperado"),
    [({}, (None, None)), (_unidade("UBS NACIONAL", "01"), ("UBS NACIONAL", "01"))],
)
def test_linha_so_nacional_leva_o_valor_nacional_se_houver(
    nacional: dict[str, object], esperado: tuple[str | None, str | None]
) -> None:
    gold, _, _ = _reconciliado(
        _row(**_unidade("UBS LOCAL", "02")), _row("90000000009", "NACIONAL", **nacional)
    )

    assert gold.filter(pl.col("CPF") == "90000000009").select(_COLUNAS).rows() == [esperado]


def test_reconciliado_atual_completa_normalizado_nacional_v1() -> None:
    store = InMemoryObjectStore()
    local = _normalize(store, _raw(store, [_row(**_unidade("UBS LOCAL", "02"))]))

    result = _reconcile(store, local, _normalized_v1(store, SourceType.CNES_NACIONAL))

    assert _read(store, _GOLD_KEY).select(_COLUNAS).rows() == [("UBS LOCAL", "02")]
    assert result.reconciliation_manifest.schema_version == "cnes-reconciliation-v3"
    assert result.divergence_manifest.schema_version == "cnes-divergence-v1"


def test_reconciliado_atual_aceita_normalizado_local_v1() -> None:
    store = InMemoryObjectStore()

    _reconcile(store, _normalized_v1(store, SourceType.CNES_LOCAL))

    assert _read(store, _GOLD_KEY).select(_COLUNAS).rows() == [(None, None)]


def test_serving_nao_muda_com_as_colunas_novas() -> None:
    payloads = []
    for unidade in ({}, _unidade("UBS LOCAL", "02")):
        store = InMemoryObjectStore()
        result = _reconcile(store, _normalize(store, _raw(store, [_row(**unidade)])))
        request = MaterializeRequest(
            tenant_id=_TENANT,
            competencia=_COMPETENCIA,
            run_id="run",
            unit_id="unit-m",
            attempt=1,
            reconciliation_manifest=result.reconciliation_manifest,
            divergence_manifest=result.divergence_manifest,
            target_keys=(f"serving/{_TENANT}/run/overview.json",),
            missing_sources=("CNES_NACIONAL/CNES_VINCULO",),
            generated_at=_NOW,
        )
        payloads.append(materialize_cnes(request, store).documents[0].payload)

    assert payloads[0] == payloads[1]
