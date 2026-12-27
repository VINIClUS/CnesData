"""Compensação do início na API com o semáforo do ambiente ativo."""

from __future__ import annotations

from dataclasses import replace
from typing import TYPE_CHECKING, Any, cast

import pytest

from apps.central_api.tests.services.test_run_planning_environment_gate import (
    _ENVIRONMENT,
    _LEASE_SECONDS,
    _RUN_ID,
    _TENANT,
    _active,
    _held,
    _planned,
    _StepFunctions,
    _stored_dispatch,
    _variant,
    adapter,
    clock,
    executor,
    gate,
    store,
)
from apps.central_api.tests.services.test_run_planning_environment_gate import (
    service as base_service,
)
from apps.data_processor.tests.orchestration.test_coordinator import _complete_dispatch
from central_api.services.run_planning import RunPlanningService
from cnes_domain.control_plane.enums import DispatchOutcome, DispatchState, RunState
from cnes_domain.orchestration.dispatch_admission import (
    AdmissionDependencies,
    EnvironmentAdmission,
)

if TYPE_CHECKING:
    from apps.central_api.tests.services.test_run_planning import _FakeObjectStore, _MutableClock
    from cnes_domain.control_plane.commands import BindRunDispatch
    from cnes_domain.control_plane.entities import Run, RunDispatch
    from cnes_infra.control_plane_store.dynamodb_adapter import DynamoDBControlPlane

__all__ = ["adapter", "base_service", "clock", "executor", "gate", "store"]


@pytest.fixture
def service(
    base_service: RunPlanningService, adapter: DynamoDBControlPlane, executor: _StepFunctions
) -> RunPlanningService:
    dependencies = AdmissionDependencies(adapter, executor, adapter)
    admission = EnvironmentAdmission(dependencies, _ENVIRONMENT, _LEASE_SECONDS)
    execution = replace(base_service._execution, admission=admission)
    return RunPlanningService(base_service._dependencies, execution, base_service._clock)


def test_resposta_perdida_do_bind_mantem_o_permit_ligado_a_execucao(  # noqa: PLR0913
    adapter: DynamoDBControlPlane,
    store: _FakeObjectStore,
    executor: _StepFunctions,
    gate: DynamoDBControlPlane,
    service: RunPlanningService,
) -> None:
    _planned(adapter, store)
    bind = adapter.bind_run_dispatch

    def _lost(command: BindRunDispatch) -> RunDispatch:
        bind(command)
        raise TimeoutError("bind_response=lost")

    adapter.bind_run_dispatch = _lost

    with pytest.raises(TimeoutError, match="bind_response=lost"):
        service.launch(_TENANT, _RUN_ID)

    stored = _stored_dispatch(adapter)
    assert executor.canceled == []
    assert stored.state is DispatchState.STARTED
    assert _held(gate).holder.dispatch_id == stored.dispatch_id
    assert _held(gate).execution_ref == stored.execution_ref


def test_callback_falho_com_onda_intermediaria_terminada_libera_a_seguinte(  # noqa: PLR0913
    adapter: DynamoDBControlPlane,
    store: _FakeObjectStore,
    executor: _StepFunctions,
    clock: _MutableClock,
    gate: DynamoDBControlPlane,
    service: RunPlanningService,
) -> None:
    _planned(adapter, store)

    def _finish_wave_then_fail(run, request, execution_ref, permit) -> None:
        _complete_dispatch(adapter, *cast("Any", (executor, store, clock)))
        raise RuntimeError("callback=down")

    with pytest.raises(RuntimeError, match="callback=down"):
        _variant(service, _finish_wave_then_fail, True).launch(_TENANT, _RUN_ID)

    run = adapter.get_run(_TENANT, _RUN_ID)
    first = _stored_dispatch(adapter)
    assert run is not None
    assert run.state is RunState.PROCESSING
    assert executor.canceled == []
    assert first.terminal_outcome is not DispatchOutcome.CANCELED

    service.launch(_TENANT, _RUN_ID)

    following = _active(adapter)
    assert following.wave_id != first.wave_id
    assert following.state is DispatchState.STARTED
    assert _held(gate).holder.dispatch_id == following.dispatch_id


def test_leitura_falha_na_compensacao_nao_cancela_e_o_reconcile_recupera(  # noqa: PLR0913
    adapter: DynamoDBControlPlane,
    store: _FakeObjectStore,
    executor: _StepFunctions,
    gate: DynamoDBControlPlane,
    service: RunPlanningService,
) -> None:
    _planned(adapter, store)
    bind, get_run = adapter.bind_run_dispatch, adapter.get_run
    bind_error = TimeoutError("bind=down")

    def _unavailable(tenant_id: str, run_id: str) -> Run | None:
        raise ConnectionError("read=down")

    def _bind_then_lose_reads(command: BindRunDispatch) -> RunDispatch:
        adapter.get_run = _unavailable
        raise bind_error

    adapter.bind_run_dispatch = _bind_then_lose_reads

    with pytest.raises(ConnectionError, match="read=down") as captured:
        service.launch(_TENANT, _RUN_ID)

    dispatch = _stored_dispatch(adapter)
    assert captured.value.__context__ is bind_error
    assert executor.canceled == []
    assert dispatch.state is DispatchState.STARTING
    assert _held(gate).holder.dispatch_id == dispatch.dispatch_id

    adapter.bind_run_dispatch, adapter.get_run = bind, get_run
    service.recover()

    assert _active(adapter).state is DispatchState.STARTED
    assert _held(gate).execution_ref == f"exec-{dispatch.dispatch_id}"
    assert len(executor.started) == 1
