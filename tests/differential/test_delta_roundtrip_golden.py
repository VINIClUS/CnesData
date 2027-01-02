"""Golden cross-language: normalize_cnes_local reconstrói S1 a partir de S0 + delta do Go."""

from __future__ import annotations

import hashlib
import json
from contextlib import nullcontext
from dataclasses import dataclass, field
from datetime import UTC, datetime
from io import BytesIO
from pathlib import Path
from typing import TYPE_CHECKING

import polars as pl
import pytest

from cnes_contracts.manifests.processing import NormalizeRequest
from cnes_contracts.manifests.raw import RawManifest, SnapshotMode, SourceType
from cnes_contracts.manifests.validation import manifest_sha256
from cnes_domain.ports.object_store import ObjectStat
from data_processor.sources.cnes.normalize_local import normalize_cnes_local

if TYPE_CHECKING:
    from contextlib import AbstractContextManager
    from typing import BinaryIO

_GOLDEN = Path(__file__).resolve().parents[1] / "fixtures" / "delta_roundtrip"
_TENANT = "354130"
_COMPETENCIA = "2026-01"
_NOW = datetime(2026, 1, 15, 12, tzinfo=UTC)
_PROVENANCE = ("_source_manifest_id", "_source_snapshot_id")
_IDENTIDADE_CANONICA = ("CPF", "CNS", "CNES", "CBO", "TIPO_VINCULO", "SUS")
_AUSENTES_NO_RAW_V1 = ("ESTABELECIMENTO", "TIPO_UNIDADE")
_RECONSTRUIDOS = (
    "upsert",
    "delete_sem_cns",
    "identidade_sem_cnes",
    "delete",
    "multiconjunto_fora_do_delta",
    "formatacao_da_identidade",
    "nulo_e_vazio_na_identidade",
)
_CENARIOS = (*_RECONSTRUIDOS, "insert_segunda_ocorrencia")


@dataclass
class _MemoryStore:
    objects: dict[str, bytes] = field(default_factory=dict)

    def put(self, key: str, body: BinaryIO, expected_sha256: str) -> ObjectStat:
        data = body.read()
        assert hashlib.sha256(data).hexdigest() == expected_sha256
        self.objects[key] = data
        return ObjectStat(key=key, size_bytes=len(data), sha256=expected_sha256)

    def open(self, key: str) -> AbstractContextManager[BinaryIO]:
        return nullcontext(BytesIO(self.objects[key]))

    def stat(self, key: str) -> ObjectStat | None:
        data = self.objects.get(key)
        if data is None:
            return None
        return ObjectStat(key=key, size_bytes=len(data), sha256=hashlib.sha256(data).hexdigest())

    def delete(self, key: str) -> None:
        self.objects.pop(key, None)

    def promote(self, source_key: str, destination_key: str, expected_sha256: str) -> ObjectStat:
        raise NotImplementedError


def _manifest(
    store: _MemoryStore, payload: Path, snapshot_id: str, previous: RawManifest | None
) -> RawManifest:
    data = payload.read_bytes()
    digest = hashlib.sha256(data).hexdigest()
    key = f"raw/{_TENANT}/CNES_LOCAL/{_COMPETENCIA}/{snapshot_id}/data.parquet"
    store.put(key, BytesIO(data), digest)
    return RawManifest(
        manifest_version=1,
        manifest_id=f"cnes-local-{snapshot_id}",
        tenant_id=_TENANT,
        source_type=SourceType.CNES_LOCAL,
        file_subtype="CNES_VINCULO",
        competencia=_COMPETENCIA,
        agent_id="agent",
        agent_version="1",
        schema_version="cnes-local-raw-v1",
        snapshot_mode=SnapshotMode.FULL if previous is None else SnapshotMode.DELTA,
        snapshot_id=snapshot_id,
        base_snapshot_id=None if previous is None else previous.snapshot_id,
        sequence=1 if previous is None else previous.sequence + 1,
        previous_manifest_sha256=None if previous is None else manifest_sha256(previous),
        object_sha256=digest,
        row_count=pl.read_parquet(BytesIO(data)).height,
        size_bytes=len(data),
        object_key=key,
        created_at=_NOW,
    )


def _normalizado(store: _MemoryStore, chain: tuple[RawManifest, ...]) -> pl.DataFrame:
    target = f"normalized/{_TENANT}/CNES_LOCAL/{_COMPETENCIA}/run/{chain[-1].snapshot_id}.parquet"
    request = NormalizeRequest(
        tenant_id=_TENANT,
        run_id="run",
        unit_id="unit",
        attempt=1,
        source_type=SourceType.CNES_LOCAL,
        raw_manifests=chain,
        target_keys=(target,),
        normalized_at=_NOW,
    )
    normalize_cnes_local(request, store)
    frame = pl.read_parquet(BytesIO(store.objects[target])).drop(_PROVENANCE)
    return frame.sort(frame.columns, nulls_last=True)


@pytest.mark.parametrize("cenario", _RECONSTRUIDOS)
def test_python_reconstroi_s1_a_partir_de_s0_e_delta_do_go(cenario: str) -> None:
    store, root = _MemoryStore(), _GOLDEN / cenario
    base = _manifest(store, root / "s0.parquet", "full-job", None)
    delta = _manifest(store, root / "delta.parquet", "delta-job", base)
    esperado = _manifest(store, root / "s1.parquet", "s1-job", None)

    reconstruido = _normalizado(store, (base, delta))

    assert reconstruido.to_dicts() == _normalizado(store, (esperado,)).to_dicts()


def test_python_recusa_delta_do_go_que_cria_segunda_ocorrencia_da_identidade() -> None:
    store, root = _MemoryStore(), _GOLDEN / "insert_segunda_ocorrencia"
    base = _manifest(store, root / "s0.parquet", "full-job", None)
    delta = _manifest(store, root / "delta.parquet", "delta-job", base)

    with pytest.raises(ValueError, match="delta_identity_repeated") as erro:
        _normalizado(store, (base, delta))

    assert str(erro.value) == (
        "delta_identity_repeated snapshot_id=delta-job delta_rows=0 state_rows=1"
    )


def _firebird(store: _MemoryStore, root: Path, snapshot: str, tmp_path: Path) -> RawManifest:
    origem = tmp_path / "firebird.parquet"
    pl.DataFrame(json.loads((root / f"{snapshot}.firebird.json").read_text())).write_parquet(origem)
    return _manifest(store, origem, "firebird-job", None)


@pytest.mark.parametrize("snapshot", ["s0", "s1"])
@pytest.mark.parametrize("cenario", _CENARIOS)
def test_raw_do_go_normaliza_igual_as_linhas_firebird_de_origem(
    cenario: str, snapshot: str, tmp_path: Path
) -> None:
    store, root = _MemoryStore(), _GOLDEN / cenario
    do_go = _manifest(store, root / f"{snapshot}.parquet", "go-job", None)
    firebird = _firebird(store, root, snapshot, tmp_path)

    normalizado = _normalizado(store, (do_go,))

    ausentes = [pl.lit(None, pl.String).alias(name) for name in _AUSENTES_NO_RAW_V1]
    esperado = _normalizado(store, (firebird,)).with_columns(ausentes)
    assert normalizado.to_dicts() == esperado.to_dicts()


@pytest.mark.parametrize("snapshot", ["s0", "s1"])
@pytest.mark.parametrize("cenario", _CENARIOS)
def test_raw_do_go_grava_a_identidade_na_forma_canonica_do_python(
    cenario: str, snapshot: str, tmp_path: Path
) -> None:
    store, root = _MemoryStore(), _GOLDEN / cenario
    colunas = list(_IDENTIDADE_CANONICA)
    firebird = _firebird(store, root, snapshot, tmp_path)

    do_go = pl.read_parquet(root / f"{snapshot}.parquet").select(colunas)

    canonica = _normalizado(store, (firebird,)).select(colunas).sort(colunas, nulls_last=True)
    assert do_go.sort(colunas, nulls_last=True).to_dicts() == canonica.to_dicts()
