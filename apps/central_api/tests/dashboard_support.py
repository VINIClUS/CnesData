"""Publicações e manifestos raw sintéticos em moto para as leituras do dashboard."""

from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from hashlib import sha256
from io import BytesIO
from typing import Any

import boto3
import polars as pl

from apps.central_api.tests.iam_route_trace import SUBJECT, TENANT
from cnes_contracts.manifests.outputs import OutputManifest, RunManifest
from cnes_contracts.manifests.raw import RawManifest, SnapshotMode, SourceType
from cnes_domain.control_plane.commands import PublicationPermit, PublishDataset
from cnes_domain.control_plane.entities import (
    DatasetVersion,
    Membership,
    OutboxEvent,
    RawManifestRecord,
    Run,
)
from cnes_domain.control_plane.enums import RunState
from cnes_domain.kernel.types import TenantId
from cnes_domain.source_catalog.registry import build_source_catalog
from cnes_infra.control_plane_store.dynamodb_adapter import DynamoDBControlPlane
from cnes_infra.object_store import S3ObjectStore
from packages.cnes_infra.tests.aws.production_values import PRODUCTION_VALUES
from packages.cnes_infra.tests.aws_backend import seed_raw_manifest
from packages.cnes_infra.tests.billing.revocation_support import create_named_table

NOW = datetime(2026, 11, 8, 11, 42, tzinfo=UTC)
NATIONAL = "CNES_NACIONAL/CNES_VINCULO"
FRAME = pl.DataFrame({"cnes": ["0000001", "0000002"], "cbo": ["225125", "223505"], "linha": [1, 2]})
FILES = ("cnes_local.parquet", "cnes.parquet", "cnes_divergences.parquet")
NORMALIZED = {
    "cnes_local.parquet": SourceType.CNES_LOCAL,
    "cnes_nacional.parquet": SourceType.CNES_NACIONAL,
}


@dataclass(frozen=True)
class Published:
    run_id: str
    competencia: str = "2026-09"
    created_at: datetime = NOW - timedelta(minutes=3)
    published_at: datetime = NOW
    missing: tuple[str, ...] = ()
    dataset: str = "cnes"
    corrupt: bool = False
    frames: Mapping[str, pl.DataFrame] = field(default_factory=lambda: dict.fromkeys(FILES, FRAME))


@dataclass(frozen=True)
class Received:
    snapshot_id: str
    source_type: SourceType = SourceType.CNES_LOCAL
    file_subtype: str = "CNES_VINCULO"
    competencia: str = "2026-09"
    rows: int = 1642
    created_at: datetime = NOW
    base: RawManifest | None = None


def _digest(body: bytes) -> str:
    return sha256(body).hexdigest()


def _parquet(frame: pl.DataFrame) -> bytes:
    buffer = BytesIO()
    frame.write_parquet(buffer)
    return buffer.getvalue()


@dataclass
class Stack:
    table: str = PRODUCTION_VALUES["AWS_CONTROL_PLANE_TABLE"]
    bucket: str = PRODUCTION_VALUES["AWS_DATA_BUCKET"]
    control: DynamoDBControlPlane = field(init=False)
    store: S3ObjectStore = field(init=False)

    def create(self) -> None:
        """Cria tabela, bucket e a membership do usuário de teste dentro do moto ativo."""
        region = PRODUCTION_VALUES["AWS_REGION"]
        ddb = boto3.client("dynamodb", region_name=region)
        s3 = boto3.client("s3", region_name=region)
        create_named_table(ddb, self.table)
        location: Any = {"LocationConstraint": region}
        s3.create_bucket(Bucket=self.bucket, CreateBucketConfiguration=location)
        self.control = DynamoDBControlPlane(ddb, self.table, lambda: NOW)
        self.store = S3ObjectStore(s3, self.bucket)
        self.control.put_membership(
            Membership(tenant_id=TENANT, user_id=SUBJECT, role="gestor", created_at=NOW)
        )

    def run(self, item: Published, state: RunState, tenant_id: TenantId = TENANT) -> Run:
        run = Run(
            tenant_id=tenant_id,
            run_id=item.run_id,
            competencia=item.competencia,
            dataset_name=item.dataset,
            state=state,
            dependencies=build_source_catalog().for_pipeline(item.dataset).dependencies,
            missing_sources=item.missing,
            created_at=item.created_at,
        )
        self.control.put_run(run)
        return run

    def publish(self, item: Published) -> None:
        """Grava parquet e RunManifest e publica pelo control plane real."""
        run = self.run(item, RunState.PUBLISHING)
        manifest = RunManifest(
            manifest_version=1,
            tenant_id=TENANT,
            dataset_name=item.dataset,
            run_id=item.run_id,
            competencia=item.competencia,
            outputs=tuple(self._output(item, filename) for filename in item.frames),
            missing_sources=item.missing,
            published_at=item.published_at,
        )
        key = f"reconciliation/{TENANT}/{item.competencia}/{item.run_id}/run-manifest.json"
        body = manifest.model_dump_json().encode()
        self.store.put(key, BytesIO(body), _digest(body))
        pointer = self.control.get_dataset_pointer(TENANT, item.dataset)
        self.control.publish_dataset(
            _publish_command(run, item, key, None if pointer is None else pointer.version_id)
        )

    def _output(self, item: Published, filename: str) -> OutputManifest:
        body = _parquet(item.frames[filename])
        origin = NORMALIZED.get(filename)
        layer: Any = "reconciliation" if origin is None else "normalized"
        source = "" if origin is None else f"/{origin}"
        key = f"{layer}/{TENANT}{source}/{item.competencia}/{item.run_id}/{filename}"
        self.store.put(key, BytesIO(body), _digest(body))
        return OutputManifest(
            manifest_version=1,
            manifest_id=f"{item.run_id}-{filename}",
            tenant_id=TENANT,
            layer=layer,
            source_type=origin,
            competencia=item.competencia,
            run_id=item.run_id,
            unit_id=f"unit-{layer}",
            attempt=1,
            schema_version="cnes-v1",
            object_key=key,
            object_sha256="0" * 64 if item.corrupt else _digest(body),
            row_count=item.frames[filename].height,
            created_at=item.published_at,
        )

    def receive(self, item: Received) -> RawManifest:
        """Grava o manifesto raw no S3 e o registra como cabeça da fonte."""
        prefix = f"raw/{TENANT}/{item.source_type}/{item.competencia}/{item.snapshot_id}"
        base = item.base
        digest = None if base is None else _digest(base.model_dump_json().encode())
        mode = SnapshotMode.FULL if base is None else SnapshotMode.DELTA
        raw = RawManifest(
            manifest_version=1,
            manifest_id=item.snapshot_id,
            tenant_id=TENANT,
            source_type=item.source_type,
            file_subtype=item.file_subtype,
            competencia=item.competencia,
            agent_id="sede-01",
            agent_version="1.4.0",
            schema_version="cnes-profissional-v1",
            snapshot_mode=mode,
            snapshot_id=item.snapshot_id,
            base_snapshot_id=None if base is None else base.snapshot_id,
            sequence=1 if base is None else base.sequence + 1,
            previous_manifest_sha256=digest,
            object_sha256="a" * 64,
            row_count=item.rows,
            size_bytes=1,
            object_key=f"{prefix}/data.parquet",
            created_at=item.created_at,
        )
        body = raw.model_dump_json().encode()
        self.store.put(f"{prefix}/manifest.json", BytesIO(body), _digest(body))
        seed_raw_manifest(self.control, _raw_record(raw, f"{prefix}/manifest.json", _digest(body)))
        return raw


def _raw_record(raw: RawManifest, key: str, digest: str) -> RawManifestRecord:
    return RawManifestRecord(
        tenant_id=TENANT,
        manifest_id=raw.manifest_id,
        manifest_key=key,
        agent_id=raw.agent_id,
        source_type=raw.source_type.value,
        file_subtype=raw.file_subtype,
        competencia=raw.competencia,
        snapshot_mode=raw.snapshot_mode.value,
        snapshot_id=raw.snapshot_id,
        base_snapshot_id=raw.base_snapshot_id,
        sequence=raw.sequence,
        previous_manifest_sha256=raw.previous_manifest_sha256,
        manifest_sha256=digest,
        created_at=raw.created_at,
    )


def _publish_command(run: Run, item: Published, key: str, expected: str | None) -> PublishDataset:
    return PublishDataset(
        version=DatasetVersion(
            tenant_id=TENANT,
            dataset_name=run.dataset_name,
            version_id=run.run_id,
            run_id=run.run_id,
            run_manifest_key=key,
            created_at=item.published_at,
        ),
        pointer_name="current",
        expected_version_id=expected,
        final_state=RunState.PUBLISHED_DEGRADED if item.missing else RunState.PUBLISHED,
        missing_sources=item.missing,
        publication_permit=PublicationPermit(
            tenant_id=TENANT, run_id=run.run_id, policy_version=0, fencing_token=0
        ),
        event=OutboxEvent(
            tenant_id=TENANT,
            event_id=f"published:{run.run_id}",
            event_type="reconciliation.published",
            aggregate_id=run.run_id,
            payload={},
            created_at=NOW,
            delivered_at=None,
        ),
    )
