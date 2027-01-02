"""Vínculos sintéticos passados pela reconciliação real do processor."""

import hashlib
from collections.abc import Sequence
from contextlib import nullcontext
from dataclasses import dataclass
from datetime import timedelta
from io import BytesIO
from typing import Any

import polars as pl

from apps.central_api.tests.dashboard_support import NATIONAL, NOW, Published, Received, Stack
from apps.central_api.tests.iam_route_trace import TENANT
from central_api.services.assignment_table import SourceIds, classify
from central_api.services.assignments import PublishedAssignments
from central_api.services.published_reader import Publication
from cnes_contracts.manifests.outputs import OutputManifest
from cnes_contracts.manifests.processing import MaterializeRequest, ReconcileRequest
from cnes_contracts.manifests.raw import RawManifest, SourceType
from cnes_domain.control_plane.entities import DatasetVersion, ManifestRef, Run, RunUnit
from cnes_domain.control_plane.enums import RunStage, RunState, RunUnitState
from cnes_domain.ports.object_store import ObjectStat
from cnes_domain.source_catalog.registry import build_source_catalog
from cnes_infra.control_plane_store._claim_actions import unit_item
from data_processor.sources.cnes.reconcile import reconcile_cnes
from data_processor.sources.cnes.serving import materialize_cnes

type Row = dict[str, Any]

RUN_ID = "run-1"
COMPETENCIA = "2026-09"
SCHEMA = {
    "CPF": pl.String,
    "CNS": pl.String,
    "NOME_PROFISSIONAL": pl.String,
    "NOME_SOCIAL": pl.String,
    "SEXO": pl.String,
    "CBO": pl.String,
    "CNES": pl.String,
    "TIPO_VINCULO": pl.String,
    "SUS": pl.String,
    "CH_TOTAL": pl.Int64,
    "CH_AMBULATORIAL": pl.Int64,
    "CH_OUTRAS": pl.Int64,
    "CH_HOSPITALAR": pl.Int64,
    "ESTABELECIMENTO": pl.String,
    "TIPO_UNIDADE": pl.String,
    "FONTE": pl.String,
}


def cns(person: int) -> str:
    return f"7{person:014d}"


def cpf(person: int) -> str:
    return f"9{person:010d}"


def row(person: int, **overrides: Any) -> Row:
    """Returns: Linha normalizada completa de um vínculo sintético."""
    base: Row = {
        "CPF": cpf(person),
        "CNS": cns(person),
        "NOME_PROFISSIONAL": f"PESSOA {person:05d}",
        "NOME_SOCIAL": None,
        "SEXO": "F",
        "CBO": "225125",
        "CNES": "2054312",
        "TIPO_VINCULO": "010101",
        "SUS": "S",
        "CH_TOTAL": 40,
        "CH_AMBULATORIAL": 40,
        "CH_OUTRAS": 0,
        "CH_HOSPITALAR": 0,
        "ESTABELECIMENTO": None,
        "TIPO_UNIDADE": None,
        "FONTE": "LOCAL",
    }
    return base | overrides


class MemoryStore:
    def __init__(self) -> None:
        self.objects: dict[str, bytes] = {}

    def put(self, key: str, body: Any, _sha: str) -> None:
        self.objects[key] = body.read()

    def open(self, key: str) -> Any:
        return nullcontext(BytesIO(self.objects[key]))

    def stat(self, key: str) -> ObjectStat:
        body = self.objects[key]
        return ObjectStat(key, len(body), hashlib.sha256(body).hexdigest())

    def put_frame(self, key: str, frame: pl.DataFrame) -> None:
        buffer = BytesIO()
        frame.write_parquet(buffer)
        self.objects[key] = buffer.getvalue()

    def frame(self, key: str) -> pl.DataFrame:
        return pl.read_parquet(BytesIO(self.objects[key]))


@dataclass(frozen=True)
class Reconciled:
    frames: dict[str, pl.DataFrame]
    manifests: tuple[OutputManifest, OutputManifest]
    missing: tuple[str, ...]
    run_id: str
    store: Any

    def serving(self) -> dict[str, Any]:
        """Returns: Payload do serving cnes/overview da mesma reconciliação."""
        request = MaterializeRequest(
            tenant_id=TENANT,
            competencia=COMPETENCIA,
            run_id=self.run_id,
            unit_id="unit-m",
            attempt=1,
            reconciliation_manifest=self.manifests[0],
            divergence_manifest=self.manifests[1],
            missing_sources=self.missing,
            target_keys=(f"serving/{TENANT}/{self.run_id}/overview.json",),
            generated_at=NOW,
        )
        payload: Any = materialize_cnes(request, self.store).documents[0].payload
        return payload

    def published(self) -> Published:
        return Published(self.run_id, missing=self.missing, frames=self.frames)

    def assignments(self) -> PublishedAssignments:
        """Returns: Vínculos classificados sem AWS, com a identidade da run."""
        version = DatasetVersion(
            tenant_id=TENANT,
            dataset_name="cnes",
            version_id=self.run_id,
            run_id=self.run_id,
            run_manifest_key=f"reconciliation/{TENANT}/2026-09/{self.run_id}/run-manifest.json",
            created_at=NOW,
        )
        run = Run(
            tenant_id=TENANT,
            run_id=self.run_id,
            competencia=COMPETENCIA,
            dataset_name="cnes",
            state=RunState.PUBLISHED,
            dependencies=build_source_catalog().for_pipeline("cnes").dependencies,
            missing_sources=self.missing,
            created_at=NOW,
        )
        other = None if self.missing else f"{self.run_id}-cnes_nacional.parquet"
        table = classify(
            self.frames["cnes.parquet"],
            self.frames["cnes_divergences.parquet"],
            SourceIds(f"{self.run_id}-cnes_local.parquet", other),
        )
        return PublishedAssignments(Publication(run, version), table)


def _normalized(store: MemoryStore, run_id: str, source: SourceType, rows: Sequence[Row]) -> Any:
    filename = f"{source.value.lower()}.parquet"
    key = f"normalized/{TENANT}/{source}/{COMPETENCIA}/{run_id}/{filename}"
    frame = pl.DataFrame(list(rows), schema=SCHEMA)
    store.put_frame(key, frame)
    manifest = OutputManifest(
        manifest_version=1,
        manifest_id=f"{run_id}-{filename}",
        tenant_id=TENANT,
        layer="normalized",
        source_type=source,
        competencia=COMPETENCIA,
        run_id=run_id,
        unit_id="unit-n",
        attempt=1,
        schema_version="cnes-normalized-v2",
        object_key=key,
        object_sha256=store.stat(key).sha256,
        row_count=frame.height,
        created_at=NOW,
    )
    return filename, frame, manifest


def reconcile(
    local: Sequence[Row], national: Sequence[Row] | None, run_id: str = RUN_ID
) -> Reconciled:
    """Returns: Saídas reais de reconcile_cnes; national nulo é fonte ausente."""
    store: Any = MemoryStore()
    sources = [_normalized(store, run_id, SourceType.CNES_LOCAL, local)]
    if national is not None:
        sources.append(_normalized(store, run_id, SourceType.CNES_NACIONAL, national))
    prefix = f"reconciliation/{TENANT}/{COMPETENCIA}/{run_id}"
    result = reconcile_cnes(
        ReconcileRequest(
            tenant_id=TENANT,
            competencia=COMPETENCIA,
            run_id=run_id,
            unit_id="unit-r",
            attempt=1,
            normalized_manifests=tuple(manifest for _, _, manifest in sources),
            reconciliation_key=f"{prefix}/cnes.parquet",
            divergence_key=f"{prefix}/cnes_divergences.parquet",
            reconciled_at=NOW,
        ),
        store,
    )
    frames = {filename: frame for filename, frame, _ in sources}
    for name in ("cnes.parquet", "cnes_divergences.parquet"):
        frames[name] = store.frame(f"{prefix}/{name}")
    manifests = (result.reconciliation_manifest, result.divergence_manifest)
    missing = () if national is not None else (NATIONAL,)
    return Reconciled(frames, manifests, missing, run_id, store)


def normalize_unit(stack: Stack, run_id: str, raws: tuple[RawManifest, ...]) -> None:
    """Grava a unidade de normalização que liga a run aos manifestos raw da fonte."""
    source = raws[0].source_type
    unit = RunUnit(
        tenant_id=TENANT,
        run_id=run_id,
        unit_id=f"unit-{source}",
        stage=RunStage.NORMALIZE,
        source_type=source,
        file_subtype="CNES_VINCULO",
        partition="all",
        depends_on_unit_ids=(),
        input_manifests=tuple(
            ManifestRef(
                manifest_id=raw.manifest_id,
                manifest_key=raw.object_key.replace("data.parquet", "manifest.json"),
            )
            for raw in raws
        ),
        state=RunUnitState.PENDING,
        attempt=0,
        fencing_token=0,
        lease_owner=None,
        lease_until=None,
        dispatch_id=None,
        output_manifests=(),
        error_code=None,
    )
    stack.control._put_direct(unit_item(unit))


def seed_assignments(control: Any, store: Any, competencia: str) -> None:
    """Publica um vínculo e o manifesto raw que o originou no control plane dado."""
    stack = Stack()
    stack.control, stack.store = control, store
    frames = reconcile([row(1)], [row(1)], "run-vinculos").frames
    created_at = NOW - timedelta(days=90)
    item = Published("run-vinculos", competencia, created_at, created_at, frames=frames)
    stack.publish(item)
    received = Received("snap-vinculos", competencia=competencia)
    normalize_unit(stack, item.run_id, (stack.receive(received),))
