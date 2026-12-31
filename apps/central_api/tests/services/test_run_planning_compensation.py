"""Falha após o StartExecution: a API preserva a execução já vinculada ou já concluída."""

from __future__ import annotations

from typing import TYPE_CHECKING

import pytest

from apps.central_api.tests.services.test_run_planning import (
    _RUN_ID,
    _TENANT,
    _FakeExecutor,
    _FakeObjectStore,
    _MutableClock,
    _run,
    _seed_full_chain,
    _service,
    _stored_dispatch,
    adapter,
    clock,
    executor,
    store,
)
from cnes_domain.control_plane.commands import ClaimRunUnit, FailRunUnit, TransitionRun
from cnes_domain.control_plane.entities import OutboxEvent
from cnes_domain.control_plane.enums import DispatchState, RunState, RunUnitState

if TYPE_CHECKING:
    from cnes_domain.control_plane.commands import BindRunDispatch
    from cnes_domain.control_plane.entities import RunDispatch
    from cnes_domain.execution.ports import StartRunExecution
    from cnes_infra.control_plane_store.dynamodb_adapter import DynamoDBControlPlane

__all__ = ["adapter", "clock", "executor", "store"]


def _event(kind: str, clock: _MutableClock) -> OutboxEvent:
    return OutboxEvent(
        tenant_id=_TENANT,
        event_id=f"{kind}:{_RUN_ID}",
        event_type=kind,
        aggregate_id=_RUN_ID,
        payload={"dataset_name": "cnes"},
        created_at=clock.now(),
        delivered_at=None,
    )


def _fail_wave_and_run(
    adapter: DynamoDBControlPlane, clock: _MutableClock, request: StartRunExecution
) -> None:
    for unit_id in request.unit_ids:
        unit = adapter.claim_run_unit(
            ClaimRunUnit(
                tenant_id=_TENANT,
                run_id=_RUN_ID,
                unit_id=unit_id,
                dispatch_id=request.dispatch_id,
                owner="worker",
                now=clock.now(),
                lease_seconds=300,
            )
        )
        assert unit is not None
        adapter.fail_run_unit(
            FailRunUnit(
                tenant_id=_TENANT,
                run_id=_RUN_ID,
                unit_id=unit_id,
                dispatch_id=request.dispatch_id,
                owner="worker",
                fencing_token=unit.fencing_token,
                error_code="boom",
                retryable=False,
            ),
            _event(f"unit.failed.{unit_id}", clock),
        )
    adapter.transition_run(
        TransitionRun(
            tenant_id=_TENANT,
            run_id=_RUN_ID,
            expected_state=RunState.PROCESSING,
            new_state=RunState.FAILED,
            missing_sources=(),
        ),
        _event("run.failed", clock),
    )


def test_resposta_perdida_do_bind_preserva_execucao_vinculada(
    adapter: DynamoDBControlPlane,
    executor: _FakeExecutor,
    store: _FakeObjectStore,
    clock: _MutableClock,
) -> None:
    adapter.put_run(_run())
    _seed_full_chain(adapter, store)
    bind = adapter.bind_run_dispatch

    def _lost(command: BindRunDispatch) -> RunDispatch:
        bind(command)
        raise TimeoutError("bind_response=lost")

    adapter.bind_run_dispatch = _lost
    service = _service(adapter, executor, store, clock)

    with pytest.raises(TimeoutError, match="bind_response=lost"):
        service.launch(_TENANT, _RUN_ID)

    stored = _stored_dispatch(adapter)
    assert executor.canceled == []
    assert stored.state is DispatchState.STARTED
    assert stored.terminal_outcome is None
    assert service.launch(_TENANT, _RUN_ID).execution_ref == stored.execution_ref
    assert len(executor.started) == 1


def test_callback_falho_com_onda_terminada_nao_cancela(
    adapter: DynamoDBControlPlane,
    executor: _FakeExecutor,
    store: _FakeObjectStore,
    clock: _MutableClock,
) -> None:
    adapter.put_run(_run())
    _seed_full_chain(adapter, store)

    def _finish_wave_then_fail(run, request, execution_ref, permit) -> None:
        _fail_wave_and_run(adapter, clock, request)
        raise RuntimeError("callback=down")

    service = _service(adapter, executor, store, clock, started=_finish_wave_then_fail)

    with pytest.raises(RuntimeError, match="callback=down"):
        service.launch(_TENANT, _RUN_ID)

    run = adapter.get_run(_TENANT, _RUN_ID)
    assert run is not None
    assert run.state is RunState.FAILED
    states = {unit.state for unit in adapter.list_run_units(_TENANT, _RUN_ID) if unit.dispatch_id}
    assert states == {RunUnitState.FAILED_FINAL, RunUnitState.SUCCEEDED_DEGRADED}
    assert executor.canceled == []
    assert _stored_dispatch(adapter).terminal_outcome is None
