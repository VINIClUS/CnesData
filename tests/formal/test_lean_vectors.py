"""Vetores do modelo Lean (formal/lean/CdcDelta) contra a reconstrução CDC em Python."""

from __future__ import annotations

import hashlib
import json
from contextlib import nullcontext
from dataclasses import dataclass, field
from datetime import UTC, datetime
from io import BytesIO
from pathlib import Path
from typing import TYPE_CHECKING, Any

import polars as pl
import pytest

from cnes_contracts.manifests.processing import NormalizeRequest
from cnes_contracts.manifests.raw import RawManifest, SnapshotMode, SourceType
from cnes_contracts.manifests.validation import manifest_sha256
from cnes_domain.ports.object_store import ObjectStat
from data_processor.pipeline.delta_reconstruction import reconstruct_from_deltas
from data_processor.pipeline.normalize_cnes_local import normalize_cnes_local

if TYPE_CHECKING:
    from collections.abc import Iterable
    from contextlib import AbstractContextManager
    from typing import BinaryIO

_VECTORS = json.loads(
    (
        Path(__file__).resolve().parents[1] / "fixtures" / "lean_vectors" / "cdc_delta.json"
    ).read_text(encoding="utf-8")
)
_SCHEMA = {"K1": pl.String, "K2": pl.String, "V": pl.Int64}
_CNES_CONSTANTES = {
    "CNS": None,
    "CNES": "0000001",
    "CBO": "010105",
    "TIPO_VINCULO": "1",
    "SUS": "S",
}
_TENANT = "354130"


def _frame(rows: list[list[Any]], schema: dict[str, type[pl.DataType]]) -> pl.DataFrame:
    return pl.DataFrame(rows, schema=schema, orient="row")


@pytest.mark.parametrize("vetor", _VECTORS["reconstruct"])
def test_reconstrucao_coincide_com_o_modelo_lean(vetor: dict[str, Any]) -> None:
    deltas = [
        _frame([row[1:] + row[:1] for row in delta], {**_SCHEMA, "_op": pl.String})
        for delta in vetor["deltas"]
    ]

    result = reconstruct_from_deltas(_frame(vetor["base"], _SCHEMA), deltas, ("K1", "K2"))

    assert [list(row) for row in result.rows()] == vetor["expected"]


@dataclass
class _MemoryStore:
    objects: dict[str, bytes] = field(default_factory=dict)

    def put(self, key: str, body: BinaryIO, expected_sha256: str) -> ObjectStat:
        data = body.read()
        self.objects[key] = data
        return ObjectStat(key=key, size_bytes=len(data), sha256=expected_sha256)

    def open(self, key: str) -> AbstractContextManager[BinaryIO]:
        return nullcontext(BytesIO(self.objects[key]))

    def stat(self, key: str) -> ObjectStat:
        data = self.objects[key]
        return ObjectStat(key=key, size_bytes=len(data), sha256=hashlib.sha256(data).hexdigest())

    def delete(self, key: str) -> None:
        raise NotImplementedError

    def promote(self, source_key: str, destination_key: str, expected_sha256: str) -> ObjectStat:
        raise NotImplementedError


def _cnes_frame(rows: Iterable[list[Any]], extra: dict[str, list[str]]) -> pl.DataFrame:
    linhas = list(rows)
    colunas = {
        "CPF": [cpf for cpf, _ in linhas],
        **{name: [value] * len(linhas) for name, value in _CNES_CONSTANTES.items()},
        "CH_TOTAL": [total for _, total in linhas],
        **extra,
    }
    return pl.DataFrame(colunas, schema=dict.fromkeys(colunas, pl.String) | {"CH_TOTAL": pl.Int64})


def _manifest(
    store: _MemoryStore, frame: pl.DataFrame, position: int, previous: RawManifest | None
) -> RawManifest:
    buffer = BytesIO()
    frame.write_parquet(buffer)
    data = buffer.getvalue()
    snapshot_id = f"delta-{position}"
    key = f"raw/{_TENANT}/CNES_LOCAL/2026-01/{snapshot_id}/data.parquet"
    store.objects[key] = data
    return RawManifest(
        manifest_version=1,
        manifest_id=f"cnes-local-{snapshot_id}",
        tenant_id=_TENANT,
        source_type=SourceType.CNES_LOCAL,
        file_subtype="CNES_VINCULO",
        competencia="2026-01",
        agent_id="agent",
        agent_version="1",
        schema_version="cnes-local-raw-v1",
        snapshot_mode=SnapshotMode.FULL if previous is None else SnapshotMode.DELTA,
        snapshot_id=snapshot_id,
        base_snapshot_id=None if previous is None else "delta-0",
        sequence=position + 1,
        previous_manifest_sha256=None if previous is None else manifest_sha256(previous),
        object_sha256=hashlib.sha256(data).hexdigest(),
        row_count=frame.height,
        size_bytes=len(data),
        object_key=key,
        created_at=datetime(2026, 1, 15, tzinfo=UTC),
    )


def _normalizar(vetor: dict[str, Any]) -> list[list[Any]]:
    store = _MemoryStore()
    chain = [_manifest(store, _cnes_frame(vetor["base"], {}), 0, None)]
    for position, delta in enumerate(vetor["deltas"], start=1):
        ops = {"_op": [row[0] for row in delta]}
        frame = _cnes_frame((row[1:] for row in delta), ops)
        chain.append(_manifest(store, frame, position, chain[-1]))
    target = f"normalized/{_TENANT}/CNES_LOCAL/2026-01/run/{chain[-1].snapshot_id}.parquet"
    request = NormalizeRequest(
        tenant_id=_TENANT,
        run_id="run",
        unit_id="unit",
        attempt=1,
        source_type=SourceType.CNES_LOCAL,
        raw_manifests=tuple(chain),
        target_keys=(target,),
        normalized_at=datetime(2026, 1, 15, tzinfo=UTC),
    )
    normalize_cnes_local(request, store)
    frame = pl.read_parquet(BytesIO(store.objects[target]))
    return [list(row) for row in frame.select("CPF", "CH_TOTAL").rows()]


@pytest.mark.parametrize("vetor", _VECTORS["guarded"])
def test_normalizacao_cnes_local_aceita_e_recusa_como_o_modelo_lean(
    vetor: dict[str, Any],
) -> None:
    if "error" in vetor:
        with pytest.raises(ValueError, match="delta_identity_repeated") as erro:
            _normalizar(vetor)

        assert str(erro.value) == vetor["error"]
        return

    assert sorted(_normalizar(vetor), key=repr) == sorted(vetor["expected"], key=repr)
