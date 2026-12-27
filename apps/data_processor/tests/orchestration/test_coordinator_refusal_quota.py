"""Recovery com recusa persistente: várias runs e passadas não esgotam a cota do ambiente."""

from __future__ import annotations

from typing import TYPE_CHECKING

import pytest

from apps.data_processor.tests.orchestration.test_coordinator import (
    _NOW,
    _TENANT,
    _full_manifests,
    _run,
)
from apps.data_processor.tests.orchestration.test_coordinator_start_refused import (
    _RIVAL,
    _coordinator,
    adapter,
)
from cnes_domain.control_plane.commands import PutRunUnits
from cnes_domain.control_plane.enums import RunState
from cnes_domain.environment_gate.execution_quota import execution_period
from cnes_domain.environment_gate.ports import UnitAdmission
from cnes_domain.orchestration.planner import PlanRequest, plan_run
from cnes_infra.control_plane.dynamodb_keys import item_key
from cnes_infra.control_plane_store.dynamodb_environment_gate import attempts_key
from data_processor.orchestration.coordinator import RecoveryFailed
from packages.cnes_infra.tests.control_plane.test_execution_quota import attempts_item
from packages.cnes_infra.tests.step_functions_refusal import RefusedOnceClient

if TYPE_CHECKING:
    from cnes_infra.control_plane_store.dynamodb_adapter import DynamoDBControlPlane

__all__ = ["adapter"]
_RUNS = ("run-a", "run-b", "run-c")
_PASSES = 4
_SPENT = tuple(f"{index:016x}" for index in range(0x1000, 0x1000 + 199))


def _seed_runs(adapter: DynamoDBControlPlane) -> None:
    for run_id in _RUNS:
        run = _run().model_copy(update={"run_id": run_id})
        adapter.put_run(run)
        plan = plan_run(PlanRequest(run=run, manifests=_full_manifests(), deployment_limit=2))
        adapter.put_run_units(
            PutRunUnits(
                tenant_id=_TENANT,
                run_id=run_id,
                expected_run_state=RunState.PROCESSING,
                units=plan.units,
            )
        )


def _attempts(adapter: DynamoDBControlPlane) -> str:
    key = item_key(*attempts_key("prod", execution_period(_NOW)))
    item = adapter._client.get_item(TableName=adapter._table_name, Key=key)["Item"]
    return item["attempts"]["N"]


def test_recusa_persistente_em_varias_runs_e_passadas_nao_esgota_a_cota(
    adapter: DynamoDBControlPlane,
) -> None:
    client = RefusedOnceClient("AccessDeniedException")
    client.refusals = len(_RUNS) * _PASSES
    coordinator, admission = _coordinator(adapter, client)
    _seed_runs(adapter)
    adapter._client.put_item(
        TableName=adapter._table_name, Item=attempts_item("prod", _NOW, _SPENT)
    )

    for _ in range(_PASSES):
        with pytest.raises(RecoveryFailed):
            coordinator.recover()
        assert _attempts(adapter) == "199"

    assert len(set(client.starts)) == len(client.starts) == client.refusals
    assert isinstance(admission.admit(_RIVAL, _NOW), UnitAdmission)
    assert _attempts(adapter) == "200"
