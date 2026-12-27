"""StartExecution recusado: a API libera o ambiente sem afrouxar o erro ambíguo."""

from __future__ import annotations

import json
from datetime import timedelta
from typing import TYPE_CHECKING, cast

import pytest

from apps.central_api.tests.services.test_run_planning import (
    _RUN_ID,
    _TENANT,
    _FakeObjectStore,
    _MutableClock,
    _run,
    _seed_full_chain,
    _stored_dispatch,
    adapter,
    clock,
    store,
)
from central_api.services.run_planning import RunPlanningDependencies, RunPlanningService
from cnes_domain.control_plane.enums import DispatchOutcome, DispatchState
from cnes_domain.environment_gate.gate import PermitHolder
from cnes_domain.environment_gate.ports import DeferralReason, DispatchDeferred, UnitAdmission
from cnes_domain.execution.ports import ExecutionCallbacks, ExecutionPolicyConfig
from cnes_domain.kernel.types import TenantId
from cnes_domain.orchestration.dispatch_admission import (
    AdmissionDependencies,
    EnvironmentAdmission,
)
from cnes_domain.source_catalog.registry import build_source_catalog
from cnes_infra.executor.step_functions import (
    ProcessorExecutionUnavailable,
    StepFunctionsExecutionProbe,
    StepFunctionsExecutor,
)
from data_processor.orchestration.coordinator import allow_execution, noop_execution_started
from packages.cnes_infra.tests.step_functions_refusal import (
    START_REFUSALS,
    STATE_MACHINE_ARN,
    RefusedOnceClient,
)

if TYPE_CHECKING:
    from botocore.client import BaseClient

    from cnes_infra.control_plane_store.dynamodb_adapter import DynamoDBControlPlane

__all__ = ["adapter", "clock", "store"]
_RIVAL = PermitHolder(TenantId("999999"), "other-run", "00000000000000ff", 1, "b" * 64)


def _planned(
    adapter: DynamoDBControlPlane,
    store: _FakeObjectStore,
    clock: _MutableClock,
    client: RefusedOnceClient,
) -> tuple[RunPlanningService, EnvironmentAdmission]:
    sfn = cast("BaseClient", client)
    probe = StepFunctionsExecutionProbe(sfn, STATE_MACHINE_ARN)
    admission = EnvironmentAdmission(AdmissionDependencies(adapter, probe, adapter), "prod", 3600)
    callbacks = ExecutionCallbacks(allow_execution, noop_execution_started)
    executor = StepFunctionsExecutor(sfn, STATE_MACHINE_ARN)
    service = RunPlanningService(
        RunPlanningDependencies(adapter, store, executor, build_source_catalog()),
        ExecutionPolicyConfig(2, 3600, callbacks, admission),
        clock.now,
    )
    adapter.put_run(_run())
    _seed_full_chain(adapter, store)
    return service, admission


@pytest.mark.parametrize("code", START_REFUSALS)
def test_recusa_definitiva_libera_o_ambiente_para_outro_tenant(
    adapter: DynamoDBControlPlane, store: _FakeObjectStore, clock: _MutableClock, code: str
) -> None:
    client = RefusedOnceClient(code)
    service, admission = _planned(adapter, store, clock, client)

    with pytest.raises(ProcessorExecutionUnavailable, match=code):
        service.launch(_TENANT, _RUN_ID)

    assert isinstance(admission.admit(_RIVAL, clock.now()), UnitAdmission)
    refused = _stored_dispatch(adapter)
    assert (refused.state, refused.terminal_outcome) == (
        DispatchState.TERMINAL,
        DispatchOutcome.FAILED,
    )
    settlement = adapter.observe_environment_gate("prod").settlement
    assert settlement is not None
    assert json.loads(settlement)["resolution"] == "START_REFUSED"


@pytest.mark.parametrize("code", START_REFUSALS)
def test_relancamento_apos_recusa_inicia_a_geracao_seguinte(
    adapter: DynamoDBControlPlane, store: _FakeObjectStore, clock: _MutableClock, code: str
) -> None:
    client = RefusedOnceClient(code)
    service, _admission = _planned(adapter, store, clock, client)
    with pytest.raises(ProcessorExecutionUnavailable, match=code):
        service.launch(_TENANT, _RUN_ID)

    relaunched = service.launch(_TENANT, _RUN_ID)

    current = _stored_dispatch(adapter)
    assert (current.generation, current.state) == (2, DispatchState.STARTED)
    assert relaunched.execution_ref == current.execution_ref
    assert client.starts[1:] == [current.dispatch_id]


@pytest.mark.parametrize(
    "refusal", [*((code, 1) for code in START_REFUSALS), ("ThrottlingException", 0)]
)
def test_recusa_sem_prova_de_envio_unico_mantem_o_permit(
    adapter: DynamoDBControlPlane,
    store: _FakeObjectStore,
    clock: _MutableClock,
    refusal: tuple[str, int],
) -> None:
    client = RefusedOnceClient(*refusal)
    service, admission = _planned(adapter, store, clock, client)
    with pytest.raises(ProcessorExecutionUnavailable, match=refusal[0]):
        service.launch(_TENANT, _RUN_ID)
    clock.advance(timedelta(days=1))

    admission.reconcile(clock.now())

    assert service.launch(_TENANT, _RUN_ID).deferred is DeferralReason.PERMIT_HELD
    held = DispatchDeferred(DeferralReason.PERMIT_HELD)
    assert admission.admit(_RIVAL, clock.now()) == held
    assert _stored_dispatch(adapter).state is DispatchState.STARTING
    assert len(client.starts) == 1
