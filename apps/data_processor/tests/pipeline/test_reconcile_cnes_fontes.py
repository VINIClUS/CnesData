"""Comparação LOCAL x NACIONAL: nomes na mesma forma e campos informados por uma fonte só."""

from __future__ import annotations

from datetime import UTC, datetime
from hashlib import sha256
from io import BytesIO
from typing import TYPE_CHECKING

import polars as pl
import pytest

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
    from cnes_contracts.manifests.outputs import OutputManifest
    from cnes_contracts.manifests.processing import ReconcileResult

_TENANT = TenantId("354130")
_COMPETENCIA = "2026-01"
_NOW = datetime(2026, 1, 15, 12, tzinfo=UTC)
_BASE = f"reconciliation/{_TENANT}/{_COMPETENCIA}/run"
_COLUNA = "_single_source_fields"
_COMPOSTO = "JOS\u00c9 CONCEI\u00c7\u00c3O"
_DECOMPOSTO = "JOSE\u0301 CONCEIC\u0327A\u0303O"
_NOMES = ("NOME_PROFISSIONAL", "NOME_SOCIAL")
_FONTES = (SourceType.CNES_LOCAL, SourceType.CNES_NACIONAL)
_TEXTOS = ("CPF", "CNS", *_NOMES, "SEXO", "CBO", "CNES", "TIPO_VINCULO", "SUS")
_HORAS = ("CH_TOTAL", "CH_AMBULATORIAL", "CH_OUTRAS", "CH_HOSPITALAR")
_SCHEMA = {
    **dict.fromkeys(_TEXTOS, pl.String),
    **dict.fromkeys(_HORAS, pl.Int64),
    **dict.fromkeys(("ESTABELECIMENTO", "TIPO_UNIDADE", "FONTE", "_op"), pl.String),
}


def _row(cpf: str = "90000000001", /, **extra: object) -> dict[str, object]:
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
        "FONTE": "LOCAL",
        **extra,
    }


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
    output = BytesIO()
    pl.DataFrame(rows, schema={name: _SCHEMA[name] for name in rows[0]}).write_parquet(output)
    body = output.getvalue()
    digest = sha256(body).hexdigest()
    store.put(key, BytesIO(body), digest)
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
        object_sha256=digest,
        row_count=len(rows),
        size_bytes=len(body),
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


def _reconcile(
    store: InMemoryObjectStore,
    local: list[dict[str, object]],
    nacional: list[dict[str, object]],
) -> ReconcileResult:
    request = ReconcileRequest(
        tenant_id=_TENANT,
        competencia=_COMPETENCIA,
        run_id="run",
        unit_id="unit-r",
        attempt=1,
        normalized_manifests=tuple(
            _normalize(store, _raw(store, rows, source))
            for rows, source in zip((local, nacional), _FONTES, strict=True)
            if rows
        ),
        reconciliation_key=f"{_BASE}/cnes.parquet",
        divergence_key=f"{_BASE}/cnes_divergences.parquet",
        reconciled_at=_NOW,
    )
    return reconcile_cnes(request, store)


def _campos(
    local: list[dict[str, object]], nacional: list[dict[str, object]]
) -> list[dict[str, list[str]]]:
    store = InMemoryObjectStore()
    result = _reconcile(store, local, nacional)
    return _read(store, result.reconciliation_manifest.object_key)[_COLUNA].to_list()


@pytest.mark.parametrize(
    ("local", "nacional"),
    [
        (_COMPOSTO, _COMPOSTO),
        (_DECOMPOSTO, _COMPOSTO),
        (_COMPOSTO, _DECOMPOSTO),
        (f" {_COMPOSTO}  ", _COMPOSTO),
    ],
)
def test_nome_igual_com_acento_nao_vira_divergencia(local: str, nacional: str) -> None:
    store = InMemoryObjectStore()

    result = _reconcile(
        store,
        [_row(**dict.fromkeys(_NOMES, local))],
        [_row(**dict.fromkeys(_NOMES, nacional))],
    )

    gold = _read(store, result.reconciliation_manifest.object_key)
    assert _read(store, result.divergence_manifest.object_key).height == 0
    assert result.kpis["match_count"] == 1
    assert result.kpis["conflict_count"] == 0
    assert gold.select(_NOMES).rows() == [(_COMPOSTO, _COMPOSTO)]


def test_nome_escrito_sem_acento_em_uma_das_fontes_continua_divergencia() -> None:
    result = _reconcile(
        InMemoryObjectStore(),
        [_row(NOME_PROFISSIONAL=_COMPOSTO)],
        [_row(NOME_PROFISSIONAL="JOSE CONCEICAO")],
    )

    assert result.kpis["conflict_count"] == 1


@pytest.mark.parametrize("source", _FONTES)
def test_as_duas_fontes_gravam_o_nome_composto_e_sem_espacos(source: SourceType) -> None:
    store = InMemoryObjectStore()
    rows = [
        _row("90000000001", NOME_PROFISSIONAL=f" {_DECOMPOSTO} ", NOME_SOCIAL=None),
        _row("90000000002", NOME_PROFISSIONAL="M\u00aa  JOS\u00c9", NOME_SOCIAL=" "),
    ]

    frame = _read(store, _normalize(store, _raw(store, rows, source)).object_key)

    assert frame.select(_NOMES).rows() == [(_COMPOSTO, None), ("M\u00aa  JOS\u00c9", "")]


def test_cadeia_de_full_antigo_e_delta_novo_sai_numa_forma_so() -> None:
    store = InMemoryObjectStore()
    full = _raw(
        store,
        [_row(cpf, NOME_PROFISSIONAL=_DECOMPOSTO) for cpf in ("90000000001", "90000000002")],
    )
    delta = [_row("90000000002", NOME_PROFISSIONAL=_COMPOSTO, _op="U")]

    manifest = _normalize(store, full, _raw(store, delta, previous=full))

    frame = _read(store, manifest.object_key)
    assert frame["NOME_PROFISSIONAL"].to_list() == [_COMPOSTO, _COMPOSTO]


def test_registra_os_campos_informados_por_uma_fonte_so() -> None:
    local = _row(NOME_SOCIAL="NOME SOCIAL", CH_OUTRAS=None, CH_TOTAL=None)
    nacional = _row(SEXO=None, CH_OUTRAS=8)

    campos = _campos([local], [nacional])

    assert campos == [{"local": ["NOME_SOCIAL", "SEXO"], "national": ["CH_TOTAL", "CH_OUTRAS"]}]


def test_zero_conta_como_informado() -> None:
    assert _campos([_row(CH_OUTRAS=0)], [_row(CH_OUTRAS=None)]) == [
        {"local": ["CH_OUTRAS"], "national": []}
    ]


@pytest.mark.parametrize("vazio", ["", "  ", None])
def test_texto_em_branco_nao_conta_como_informado(vazio: str | None) -> None:
    local = _row(NOME_SOCIAL=vazio, SEXO=vazio)

    assert _campos([local], [_row(NOME_SOCIAL=None, SEXO="M")]) == [
        {"local": [], "national": ["SEXO"]}
    ]


def test_valores_diferentes_nas_duas_fontes_nao_entram_na_coluna() -> None:
    assert _campos([_row(CH_TOTAL=40)], [_row(CH_TOTAL=30)]) == [{"local": [], "national": []}]


def test_nome_e_tipo_do_estabelecimento_ficam_fora_da_coluna() -> None:
    local = _row(ESTABELECIMENTO="UBS TESTE", TIPO_UNIDADE="02")

    assert _campos([local], [_row()]) == [{"local": [], "national": []}]


def test_linha_de_uma_fonte_so_tem_listas_vazias() -> None:
    vazias = {"local": [], "national": []}

    assert _campos([_row("90000000001")], [_row("90000000002")]) == [vazias, vazias]
    assert _campos([_row()], []) == [vazias]


def test_coluna_e_a_ultima_do_reconciliado_v3() -> None:
    store = InMemoryObjectStore()

    result = _reconcile(store, [_row()], [_row()])

    gold = _read(store, result.reconciliation_manifest.object_key)
    assert gold.columns[-2:] == ["_source_manifest_ids", _COLUNA]
    assert gold.schema[_COLUNA] == pl.Struct(
        {"local": pl.List(pl.String), "national": pl.List(pl.String)}
    )
    assert result.reconciliation_manifest.schema_version == "cnes-reconciliation-v3"
    assert result.divergence_manifest.schema_version == "cnes-divergence-v1"


def test_serving_e_igual_com_e_sem_a_coluna() -> None:
    store = InMemoryObjectStore()
    result = _reconcile(store, [_row(CH_OUTRAS=None)], [_row(CH_OUTRAS=8, CH_TOTAL=30)])
    key = result.reconciliation_manifest.object_key
    request = MaterializeRequest(
        tenant_id=_TENANT,
        competencia=_COMPETENCIA,
        run_id="run",
        unit_id="unit-m",
        attempt=1,
        reconciliation_manifest=result.reconciliation_manifest,
        divergence_manifest=result.divergence_manifest,
        target_keys=(f"serving/{_TENANT}/run/overview.json",),
        missing_sources=(),
        generated_at=_NOW,
    )
    com_coluna = materialize_cnes(request, store).documents[0].payload
    antigo = BytesIO()
    _read(store, key).drop(_COLUNA).write_parquet(antigo)
    store.objects[key] = antigo.getvalue()

    assert materialize_cnes(request, store).documents[0].payload == com_coluna
