"""Semáforo de geração superada: sai com prova de fim ou de recusa, nunca só por ausência."""

from __future__ import annotations

import json
from datetime import timedelta
from typing import TYPE_CHECKING, Any, cast

import pytest
from botocore.exceptions import ClientError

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
from cnes_domain.control_plane.enums import DispatchState
from cnes_domain.environment_gate.gate import PermitHolder
from cnes_domain.environment_gate.ports import DeferralReason, DispatchDeferred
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
from data_processor.orchestration.coordinator import (
    CoordinatorDependencies,
    PipelineCoordinator,
    RecoveryFailed,
    allow_execution,
)
from packages.cnes_infra.tests.step_functions_refusal import STATE_MACHINE_ARN

if TYPE_CHECKING:
    from botocore.client import BaseClient

    from cnes_infra.control_plane_store.dynamodb_adapter import DynamoDBControlPlane
    from data_processor.orchestration.publisher import DatasetPublisher

__all__ = ["adapter", "clock", "store"]
_RIVAL = PermitHolder(TenantId("999999"), "other-run", "00000000000000ff", 1, "b" * 64)
_HELD = DispatchDeferred(DeferralReason.PERMIT_HELD)


class _StepFunctions:
    """`describe_failures` são os códigos dos próximos DescribeExecution que falham."""

    def __init__(self) -> None:
        self.refuse_next = False
        self.describe_failures: list[str] = []
        self.executions: dict[str, dict[str, Any]] = {}

    def start_execution(self, **kwargs: str) -> dict[str, Any]:
        if self.refuse_next:
            self.refuse_next = False
            response: Any = {
                "Error": {"Code": "ExecutionLimitExceeded"},
                "ResponseMetadata": {"HTTPStatusCode": 400, "RetryAttempts": 0},
            }
            raise ClientError(response, "StartExecution")
        arn = STATE_MACHINE_ARN.replace("stateMachine", "execution") + f":{kwargs['name']}"
        self.executions[arn] = {"executionArn": arn, "status": "RUNNING", "input": kwargs["input"]}
        return {"executionArn": arn}

    def describe_execution(self, **kwargs: str) -> dict[str, Any]:
        if self.describe_failures:
            code = self.describe_failures.pop(0)
            raise ClientError({"Error": {"Code": code}}, "DescribeExecution")
        if kwargs["executionArn"] not in self.executions:
            raise ClientError({"Error": {"Code": "ExecutionDoesNotExist"}}, "DescribeExecution")
        return self.executions[kwargs["executionArn"]]

    def stop_execution(self, **kwargs: str) -> None:
        self.executions[kwargs["executionArn"]]["status"] = "ABORTED"


class _Runtime:
    def __init__(
        self, adapter: DynamoDBControlPlane, store: _FakeObjectStore, clock: _MutableClock
    ) -> None:
        self.adapter, self.clock, self.client = adapter, clock, _StepFunctions()
        self.callback_failure: list[str] | None = None
        sfn = cast("BaseClient", self.client)
        executor = StepFunctionsExecutor(sfn, STATE_MACHINE_ARN)
        probe = StepFunctionsExecutionProbe(sfn, STATE_MACHINE_ARN)
        dependencies = AdmissionDependencies(adapter, probe, adapter)
        self.admission = EnvironmentAdmission(dependencies, "prod", 3600)
        callbacks = ExecutionCallbacks(allow_execution, self._started)
        execution = ExecutionPolicyConfig(2, 3600, callbacks, self.admission)
        self.api = RunPlanningService(
            RunPlanningDependencies(adapter, store, executor, build_source_catalog()),
            execution,
            clock.now,
        )
        publisher = cast("DatasetPublisher", None)
        self.coordinator = PipelineCoordinator(
            CoordinatorDependencies(adapter, executor, publisher, clock.now), execution
        )
        adapter.put_run(_run())
        _seed_full_chain(adapter, store)

    def _started(self, *_args: object) -> None:
        if self.callback_failure is not None:
            self.client.describe_failures = self.callback_failure
            self.callback_failure = None
            raise RuntimeError("callback_failed")

    def recover_next_day(self) -> None:
        self.clock.advance(timedelta(days=1))
        try:
            self.coordinator.recover()
        except RecoveryFailed:
            return

    def permit_generation(self) -> int | None:
        permit = self.adapter.observe_environment_gate("prod").permit
        return None if permit is None else permit.generation


@pytest.fixture
def runtime(
    adapter: DynamoDBControlPlane, store: _FakeObjectStore, clock: _MutableClock
) -> _Runtime:
    return _Runtime(adapter, store, clock)


@pytest.mark.parametrize("throttled", [1, 2, 3])
def test_semaforo_acompanha_a_geracao_da_run_apos_describe_falhar(
    runtime: _Runtime, throttled: int
) -> None:
    runtime.callback_failure = ["ThrottlingException"] * throttled
    with pytest.raises(ProcessorExecutionUnavailable, match="ThrottlingException"):
        runtime.api.launch(_TENANT, _RUN_ID)
    assert runtime.permit_generation() == 1

    for _ in range(4):
        runtime.recover_next_day()

    current = _stored_dispatch(runtime.adapter)
    assert current.generation > 1
    assert current.state is DispatchState.STARTED
    assert runtime.permit_generation() == current.generation


@pytest.mark.parametrize("throttled", [1, 2, 3])
def test_recusa_com_probe_falhando_nao_prende_a_geracao_seguinte(
    runtime: _Runtime, throttled: int
) -> None:
    runtime.client.refuse_next = True
    runtime.client.describe_failures = ["ThrottlingException"] * throttled
    with pytest.raises(ProcessorExecutionUnavailable, match="ThrottlingException"):
        runtime.api.launch(_TENANT, _RUN_ID)

    for _ in range(throttled):
        runtime.clock.advance(timedelta(days=1))
        try:
            runtime.api.launch(_TENANT, _RUN_ID)
        except ProcessorExecutionUnavailable:
            continue

    current = _stored_dispatch(runtime.adapter)
    assert (current.generation, current.state) == (throttled + 1, DispatchState.STARTED)
    assert runtime.permit_generation() == current.generation
    settlement = runtime.adapter.observe_environment_gate("prod").settlement
    assert settlement is not None
    proof = json.loads(settlement)
    assert (proof["resolution"], proof["generation"]) == ("START_REFUSED", 1)


def test_reserva_vencida_nunca_enviada_nao_prende_a_geracao_seguinte(
    runtime: _Runtime, monkeypatch: pytest.MonkeyPatch
) -> None:
    with monkeypatch.context() as patch:
        patch.setattr(runtime.adapter, "claim_run_dispatch_start", _connection_lost)
        with pytest.raises(ConnectionError):
            runtime.api.launch(_TENANT, _RUN_ID)
    assert runtime.permit_generation() == 1
    runtime.client.describe_failures = ["ThrottlingException"]

    runtime.recover_next_day()

    current = _stored_dispatch(runtime.adapter)
    assert (current.generation, current.state) == (2, DispatchState.STARTED)
    assert runtime.permit_generation() == 2


def test_ausencia_atrasada_de_execucao_compensada_mantem_o_semaforo_ate_o_fim_visivel(
    runtime: _Runtime, monkeypatch: pytest.MonkeyPatch
) -> None:
    with monkeypatch.context() as patch:
        patch.setattr(runtime.adapter, "bind_run_dispatch", _connection_lost)
        runtime.client.describe_failures = ["ExecutionDoesNotExist"]
        with pytest.raises(ConnectionError):
            runtime.api.launch(_TENANT, _RUN_ID)
    runtime.client.describe_failures = ["ExecutionDoesNotExist"] * 3

    runtime.recover_next_day()

    assert _stored_dispatch(runtime.adapter).generation == 2
    assert runtime.permit_generation() == 1
    assert len(runtime.client.executions) == 1
    assert runtime.admission.admit(_RIVAL, runtime.clock.now()) == _HELD
    assert runtime.client.describe_failures == []

    runtime.recover_next_day()

    current = _stored_dispatch(runtime.adapter)
    assert current.state is DispatchState.STARTED
    assert runtime.permit_generation() == current.generation


def _connection_lost(*_args: object) -> None:
    raise ConnectionError("lost")
