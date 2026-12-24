"""Crash entre o CAS do ponteiro e o sink de auditoria reentrega sem republicar."""

from __future__ import annotations

import hashlib
from dataclasses import dataclass
from datetime import UTC, datetime
from io import BytesIO
from types import SimpleNamespace
from typing import TYPE_CHECKING, cast

import pytest

from cnes_contracts.manifests.outputs import OutputManifest
from cnes_domain.control_plane.entities import ManifestRef, OutboxEvent, Run, RunDependency, RunUnit
from cnes_domain.control_plane.enums import RunStage, RunState, RunUnitState
from cnes_domain.kernel.types import TenantId
from cnes_domain.outbox.dispatcher import DispatchResult, dispatch_once
from data_processor.orchestration.attempt_store import attempt_object_key, unit_attempt_prefix
from data_processor.orchestration.publisher import DatasetPublisher, PublishRequest
from scripts.memory_object_store import InMemoryObjectStore

if TYPE_CHECKING:
    from cnes_infra.control_plane_store.dynamodb_adapter import DynamoDBControlPlane

pytestmark = [pytest.mark.chaos]

_TENANT = TenantId("354130")
_COMPETENCIA = "2026-01"
_NOW = datetime(2026, 1, 15, 12, tzinfo=UTC)


@dataclass(frozen=True, slots=True)
class _Publicacao:
    run: Run
    units: tuple[RunUnit, ...]


class _SinkEmMemoria:
    def __init__(self, *, falhar_antes: bool = False, falhar_apos: bool = False) -> None:
        self.falhar_antes = falhar_antes
        self.falhar_apos = falhar_apos
        self.falhas = 0
        self.eventos: list[OutboxEvent] = []

    def append(self, event: OutboxEvent) -> None:
        if self.falhar_antes:
            self.falhas += 1
            raise OSError("audit_sink=indisponivel")
        self.eventos.append(event)
        if self.falhar_apos:
            self.falhas += 1
            self.falhar_apos = False
            raise OSError("audit_sink=falha_apos_escrita")


@pytest.fixture
def adapter():
    from packages.cnes_infra.tests.aws_backend import open_dynamodb_plane

    with open_dynamodb_plane(lambda: _NOW) as control_plane:
        yield control_plane


@pytest.fixture
def store() -> InMemoryObjectStore:
    return InMemoryObjectStore()


def _chave_run_manifest(run_id: str) -> str:
    return f"reconciliation/{_TENANT}/{_COMPETENCIA}/{run_id}/run-manifest.json"


def _semear(store: InMemoryObjectStore, run_id: str) -> _Publicacao:
    run = Run(
        tenant_id=_TENANT,
        run_id=run_id,
        competencia=_COMPETENCIA,
        dataset_name="gold",
        state=RunState.PUBLISHING,
        dependencies=(RunDependency(source_type="CNES", file_subtype="ST", required=True),),
        missing_sources=(),
        created_at=_NOW,
    )
    body = f"payload-{run_id}".encode()
    digest = hashlib.sha256(body).hexdigest()
    object_key = f"reconciliation/{_TENANT}/{_COMPETENCIA}/{run_id}/part-a.parquet"
    manifest = OutputManifest(
        manifest_version=1,
        manifest_id=f"manifest-{run_id}",
        tenant_id=_TENANT,
        layer="reconciliation",
        source_type=None,
        competencia=_COMPETENCIA,
        run_id=run_id,
        unit_id="unit-m",
        attempt=1,
        schema_version="gold-v1",
        object_key=object_key,
        object_sha256=digest,
        row_count=10,
        created_at=_NOW,
    )
    prefix = unit_attempt_prefix(
        cast(
            "RunUnit",
            SimpleNamespace(tenant_id=_TENANT, run_id=run_id, unit_id="unit-m", attempt=1),
        )
    )
    source_key = attempt_object_key(prefix, object_key)
    store.put(source_key, BytesIO(body), digest)
    sidecar_key = attempt_object_key(prefix, f"manifests/{manifest.manifest_id}/manifest.json")
    payload = manifest.model_dump_json(exclude_none=False, by_alias=False).encode()
    store.put(sidecar_key, BytesIO(payload), hashlib.sha256(payload).hexdigest())
    ref = ManifestRef(manifest_id=manifest.manifest_id, manifest_key=sidecar_key)
    unit = RunUnit(
        tenant_id=_TENANT,
        run_id=run_id,
        unit_id="unit-m",
        stage=RunStage.MATERIALIZE,
        source_type=None,
        file_subtype=None,
        partition="all",
        depends_on_unit_ids=("unit-upstream",),
        input_manifests=(),
        state=RunUnitState.SUCCEEDED,
        attempt=1,
        fencing_token=1,
        lease_owner=None,
        lease_until=None,
        dispatch_id=None,
        output_manifests=(ref,),
        error_code=None,
    )
    return _Publicacao(run=run, units=(unit,))


def _publicar(store: InMemoryObjectStore, adapter: DynamoDBControlPlane, run_id: str):
    publicacao = _semear(store, run_id)
    adapter.put_run(publicacao.run)
    publisher = DatasetPublisher(store=store, control_plane=adapter)
    request = PublishRequest(
        run=publicacao.run, units=publicacao.units, expected_version_id=None, now=_NOW
    )
    return publisher.publish(request)


def test_crash_apos_pointer_antes_do_sink_reenvia_sem_republicar(adapter, store) -> None:
    run_id = "run-audit"
    resultado = _publicar(store, adapter, run_id)
    manifest_stat_antes = store.stat(_chave_run_manifest(run_id))

    indisponivel = _SinkEmMemoria(falhar_antes=True)
    primeiro = dispatch_once(adapter, indisponivel, _NOW)
    assert primeiro == DispatchResult(delivered=0, failed=1)
    assert indisponivel.falhas == 1

    sink = _SinkEmMemoria()
    segundo = dispatch_once(adapter, sink, _NOW)
    terceiro = dispatch_once(adapter, sink, _NOW)

    assert segundo == DispatchResult(delivered=1, failed=0)
    assert terceiro == DispatchResult(delivered=0, failed=0)
    assert adapter.read_outbox_page(None, 10).events == ()
    assert [e.event_id for e in sink.eventos] == [f"reconciliation.published:{_TENANT}:{run_id}"]
    assert adapter.get_dataset_pointer(_TENANT, "gold") == resultado.pointer
    assert store.stat(_chave_run_manifest(run_id)) == manifest_stat_antes


def test_falha_apos_escrita_do_sink_reentrega_com_mesmo_event_id(adapter, store) -> None:
    run_id = "run-audit-torn"
    _publicar(store, adapter, run_id)

    sink = _SinkEmMemoria(falhar_apos=True)
    primeira = dispatch_once(adapter, sink, _NOW)
    assert primeira == DispatchResult(delivered=0, failed=1)

    segunda = dispatch_once(adapter, sink, _NOW)

    assert segunda == DispatchResult(delivered=1, failed=0)
    assert adapter.read_outbox_page(None, 10).events == ()
    assert {e.event_id for e in sink.eventos} == {f"reconciliation.published:{_TENANT}:{run_id}"}
