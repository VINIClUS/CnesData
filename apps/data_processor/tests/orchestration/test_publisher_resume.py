"""Retomada da publicação depois que o manifest da run já foi gravado."""

from __future__ import annotations

from datetime import timedelta
from hashlib import sha256
from io import BytesIO
from typing import TYPE_CHECKING
from unittest.mock import MagicMock

import pytest

from apps.data_processor.tests.orchestration.test_publisher import (
    _NOW,
    _RUN_ID,
    _TENANT,
    _FakeObjectStore,
    _materialize_unit,
    _run,
    _seed_manifest,
)
from cnes_contracts.manifests.outputs import RunManifest
from cnes_domain.control_plane import (
    DatasetVersion,
    OutboxEvent,
    PublicationPermit,
    PublishDataset,
)
from cnes_domain.control_plane.enums import RunState
from cnes_domain.control_plane.errors import Conflict
from cnes_domain.execution.ports import ExecutionCallbacks, ExecutionPolicyConfig
from data_processor.orchestration.coordinator import CoordinatorDependencies, PipelineCoordinator
from data_processor.orchestration.publisher import DatasetPublisher, PublishRequest
from packages.cnes_infra.tests.aws_backend import open_dynamodb_plane, open_s3_store

if TYPE_CHECKING:
    from collections.abc import Iterator
    from datetime import datetime

    from cnes_domain.control_plane import DatasetPointer, RunUnit
    from cnes_infra.control_plane_store.dynamodb_adapter import DynamoDBControlPlane
    from cnes_infra.object_store.s3 import S3ObjectStore

_LATER = _NOW + timedelta(seconds=1)
_MANIFEST_KEY = f"reconciliation/{_TENANT}/2026-01/{_RUN_ID}/run-manifest.json"


@pytest.fixture
def adapter() -> Iterator[DynamoDBControlPlane]:
    with open_dynamodb_plane(lambda: _LATER) as control_plane:
        control_plane.put_run(_run())
        yield control_plane


@pytest.fixture
def store(adapter: DynamoDBControlPlane) -> Iterator[S3ObjectStore]:
    with open_s3_store() as opened:
        yield opened


def _seed_unit(store: S3ObjectStore, suffix: str) -> RunUnit:
    seed = _FakeObjectStore()
    _, ref = _seed_manifest(seed, "unit-m", 1, suffix=suffix)
    for key, body in seed.objects.items():
        store.put(key, BytesIO(body), sha256(body).hexdigest())
    return _materialize_unit((ref,))


def _request(unit: RunUnit, now: datetime) -> PublishRequest:
    return PublishRequest(run=_run(), units=(unit,), expected_version_id=None, now=now)


def _fail_pointer_once(adapter: DynamoDBControlPlane, monkeypatch: pytest.MonkeyPatch) -> None:
    publish = adapter.publish_dataset

    def fail(_command: PublishDataset) -> DatasetPointer:
        monkeypatch.setattr(adapter, "publish_dataset", publish)
        raise TimeoutError("dynamodb=down")

    monkeypatch.setattr(adapter, "publish_dataset", fail)


def _publish_newer(adapter: DynamoDBControlPlane) -> DatasetPointer:
    run_id = "run-0-newer"
    adapter.put_run(_run(run_id).model_copy(update={"competencia": "2026-02"}))
    return adapter.publish_dataset(
        PublishDataset(
            version=DatasetVersion(
                tenant_id=_TENANT,
                dataset_name="gold",
                version_id=run_id,
                run_id=run_id,
                run_manifest_key=f"reconciliation/{_TENANT}/2026-02/{run_id}/run-manifest.json",
                created_at=_NOW,
            ),
            pointer_name="current",
            expected_version_id=None,
            final_state=RunState.PUBLISHED,
            missing_sources=(),
            publication_permit=PublicationPermit(
                tenant_id=_TENANT, run_id=run_id, policy_version=0, fencing_token=0
            ),
            event=OutboxEvent(
                tenant_id=_TENANT,
                event_id=f"published:{run_id}",
                event_type="reconciliation.published",
                aggregate_id=run_id,
                payload={},
                created_at=_NOW,
                delivered_at=None,
            ),
        )
    )


def _stored_manifest(store: S3ObjectStore) -> bytes:
    with store.open(_MANIFEST_KEY) as stream:
        return stream.read()


def test_retomada_com_relogio_posterior_publica_apos_falha_no_pointer(adapter, store, monkeypatch):
    unit = _seed_unit(store, "a")
    publisher = DatasetPublisher(store=store, control_plane=adapter)
    _fail_pointer_once(adapter, monkeypatch)
    with pytest.raises(TimeoutError):
        publisher.publish(_request(unit, _NOW))
    recorded = _stored_manifest(store)
    assert adapter.get_run(_TENANT, _RUN_ID).state is RunState.PUBLISHING

    result = publisher.publish(_request(unit, _LATER))

    assert adapter.get_dataset_pointer(_TENANT, "gold") == result.pointer
    assert result.pointer.version_id == _RUN_ID
    assert adapter.get_run(_TENANT, _RUN_ID).state is RunState.PUBLISHED
    assert result.run_manifest.published_at == _NOW
    assert result.version.created_at == _LATER
    assert _stored_manifest(store) == recorded
    assert RunManifest.model_validate_json(recorded) == result.run_manifest


def test_manifest_existente_com_saidas_divergentes_segue_recusado(adapter, store, monkeypatch):
    publisher = DatasetPublisher(store=store, control_plane=adapter)
    _fail_pointer_once(adapter, monkeypatch)
    with pytest.raises(TimeoutError):
        publisher.publish(_request(_seed_unit(store, "a"), _NOW))
    recorded = _stored_manifest(store)

    with pytest.raises(Conflict, match="object=immutable"):
        publisher.publish(_request(_seed_unit(store, "b"), _LATER))

    assert _stored_manifest(store) == recorded
    assert adapter.get_dataset_pointer(_TENANT, "gold") is None
    assert adapter.get_run(_TENANT, _RUN_ID).state is RunState.PUBLISHING


def test_retomada_de_run_antiga_nao_toma_o_pointer_da_mais_nova(adapter, store, monkeypatch):
    unit = _seed_unit(store, "a")
    publisher = DatasetPublisher(store=store, control_plane=adapter)
    _fail_pointer_once(adapter, monkeypatch)
    with pytest.raises(TimeoutError):
        publisher.publish(_request(unit, _NOW))
    winner = _publish_newer(adapter)
    dependencies = CoordinatorDependencies(
        control_plane=adapter, executor=MagicMock(), publisher=publisher, clock=lambda: _LATER
    )
    monkeypatch.setattr(adapter, "list_run_units", lambda *_: (unit,))

    execution = ExecutionPolicyConfig(2, 300, ExecutionCallbacks(MagicMock(), MagicMock()))
    result = PipelineCoordinator(dependencies, execution).resume(_TENANT, _RUN_ID)

    assert result.state is RunState.PUBLISHED
    assert adapter.get_dataset_pointer(_TENANT, "gold") == winner
    assert adapter.get_dataset_version(_TENANT, "gold", _RUN_ID).created_at == _LATER
