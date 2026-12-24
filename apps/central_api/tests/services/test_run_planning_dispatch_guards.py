"""Guardas do dispatch: identidade, reentrada, reconcile, perfis e quota mensal dos dois callers."""

from __future__ import annotations

from dataclasses import dataclass, field, replace
from datetime import timedelta
from typing import TYPE_CHECKING, Any, cast

import pytest
from botocore.exceptions import ClientError, ReadTimeoutError

from apps.central_api.tests.services.test_run_planning import (
    _COMPETENCIA,
    _NOW,
    _RUN_ID,
    _TENANT,
    _run,
    _seed_full_chain,
)
from apps.central_api.tests.services.test_run_planning_environment_gate import (
    _ENDPOINT,
    _ENVIRONMENT,
    _GRACE,
    _NEXT,
    _ORPHAN,
    _ORPHAN_REF,
    _active,
    _admission,
    _claim,
    _held,
    _hold,
    _holder,
    _next_acquire,
    _permit,
    _planned,
    _variant,
    adapter,
    clock,
    executor,
    gate,
    service,
    store,
)
from central_api.services.run_planning import RunPlanningService
from cnes_domain.control_plane.entities import RawManifestRecord
from cnes_domain.control_plane.enums import DispatchState, RunState
from cnes_domain.environment_gate.execution_quota import execution_period
from cnes_domain.environment_gate.gate import AcquisitionStatus, ClosePromotionFence
from cnes_domain.environment_gate.ports import (
    UNGATED_ADMISSION,
    DeferralReason,
    DispatchDeferred,
    UnitAdmission,
)
from cnes_domain.execution.ports import ExecutionCallbacks, ExecutionPermit, ExecutionStatus
from cnes_infra.control_plane.dynamodb_keys import item_key
from cnes_infra.control_plane_store.dynamodb_environment_gate import attempts_key
from cnes_infra.executor.step_functions import ProcessorExecutionUnavailable
from data_processor.orchestration.coordinator import (
    CoordinatorDependencies,
    PipelineCoordinator,
    noop_execution_started,
)
from data_processor.orchestration.publisher import DatasetPublisher

if TYPE_CHECKING:
    from collections.abc import Callable
    from datetime import datetime

    from apps.central_api.tests.services.test_run_planning import (
        _FakeObjectStore,
        _MutableClock,
    )
    from apps.central_api.tests.services.test_run_planning_environment_gate import (
        _StepFunctions,
    )
    from central_api.services.run_planning import RunLaunchResult
    from cnes_domain.control_plane.entities import Run, RunDispatch, RunUnit
    from cnes_domain.environment_gate.gate import PermitHolder
    from cnes_domain.environment_gate.ports import ExecutionObservation
    from cnes_domain.kernel.types import TenantId
    from cnes_infra.control_plane_store.dynamodb_adapter import DynamoDBControlPlane
    from data_processor.orchestration.coordinator import CoordinatorResult

type _Pass = Callable[[], RunLaunchResult | CoordinatorResult]
type _Caller = Callable[[RunPlanningService], _Pass]

__all__ = ["adapter", "clock", "executor", "gate", "service", "store"]
_FENCE_DEFERRED = [(RunState.PROCESSING, DeferralReason.FENCE_CLOSED)]
_WAITING_RUN_IDS = ("run-1", "run-2", "run-3")
_QUOTA_DEFERRED = DeferralReason.MONTHLY_ATTEMPTS_EXHAUSTED


@dataclass
class _AdmissionRecorder:
    """`DispatchAdmissionPort` que só registra as chamadas recebidas."""

    calls: list[str] = field(default_factory=list[str])

    def admit(self, holder: PermitHolder, now: datetime) -> UnitAdmission | DispatchDeferred:
        self.calls.append("admit")
        return UnitAdmission(None, None)

    def confirm(self, admission: UnitAdmission, execution_ref: str, now: datetime) -> None:
        self.calls.append("confirm")

    def settle(self, holder: PermitHolder, now: datetime) -> None:
        self.calls.append("settle")

    def reconcile(self, now: datetime) -> None:
        self.calls.append("reconcile")


def _foreign(run: Run, dispatch: RunDispatch, requested_limit: int) -> ExecutionPermit:
    return ExecutionPermit(
        tenant_id=run.tenant_id,
        run_id="run-foreign",
        max_concurrency=requested_limit,
        policy_version=0,
        fencing_token=0,
    )


def _throttled(dispatch_id: str) -> ExecutionObservation:
    raise ProcessorExecutionUnavailable("ThrottlingException")


def _waiting_with_closed_fence(
    adapter: DynamoDBControlPlane,
    store: _FakeObjectStore,
    gate: DynamoDBControlPlane,
    clock: _MutableClock,
) -> None:
    adapter.put_run(_run(state=RunState.WAITING_INPUTS))
    _seed_full_chain(adapter, store)
    _hold(gate, clock, _ORPHAN_REF)
    assert gate.close_promotion_fence(ClosePromotionFence(_ENVIRONMENT, "release-2", clock.now()))


def _cancel_requested_with_claimed_unit(
    adapter: DynamoDBControlPlane,
    service: RunPlanningService,
    clock: _MutableClock,
) -> None:
    service.launch(_TENANT, _RUN_ID)
    adapter.claim_run_unit(_claim(_active(adapter), clock))
    canceling = cast("Run", adapter.get_run(_TENANT, _RUN_ID))
    adapter.put_run(canceling.model_copy(update={"state": RunState.CANCEL_REQUESTED}))


def _with_execution(service: RunPlanningService, **changes: Any) -> RunPlanningService:
    execution = replace(service._execution, **changes)
    return RunPlanningService(service._dependencies, execution, service._clock)


def _ambiguous_launch(
    adapter: DynamoDBControlPlane,
    store: _FakeObjectStore,
    executor: _StepFunctions,
    production: RunPlanningService,
) -> RunDispatch:
    _planned(adapter, store)
    executor.start_error = ReadTimeoutError(endpoint_url=_ENDPOINT)
    with pytest.raises(ReadTimeoutError):
        production.launch(_TENANT, _RUN_ID)
    executor.start_error = None
    return _active(adapter)


def _close_fence(gate: DynamoDBControlPlane, clock: _MutableClock) -> None:
    assert gate.close_promotion_fence(ClosePromotionFence(_ENVIRONMENT, "release-3", clock.now()))


def _coordinator(service: RunPlanningService) -> PipelineCoordinator:
    deps = service._dependencies
    publisher = DatasetPublisher(store=deps.object_store, control_plane=deps.control_plane)
    return PipelineCoordinator(
        CoordinatorDependencies(
            control_plane=deps.control_plane,
            executor=deps.executor,
            publisher=publisher,
            clock=service._clock,
        ),
        service._execution,
    )


def _initial(service: RunPlanningService) -> _Pass:
    return lambda: service.launch(_TENANT, _RUN_ID)


def _recovery(service: RunPlanningService) -> _Pass:
    # The processor resumes only PROCESSING runs: the API plans this one without dispatching.
    _variant(service, noop_execution_started, dispatch_enabled=False).launch(_TENANT, _RUN_ID)
    coordinator = _coordinator(service)
    return lambda: coordinator.recover(limit=10)[0]


_CALLERS: list[_Caller] = [_initial, _recovery]


def _exhaust(gate: DynamoDBControlPlane, clock: _MutableClock) -> None:
    # Lazy: the n-plus-1 CI job collects these tests without moto installed.
    from packages.cnes_infra.tests.control_plane import test_execution_quota as quota

    item = quota.attempts_item(_ENVIRONMENT, clock.now(), quota.EXHAUSTING_IDS)
    gate._client.put_item(TableName=gate._table_name, Item=item)


def _throttled_write(**request: Any) -> Any:
    raise ClientError(cast("Any", {"Error": {"Code": "ThrottlingException"}}), "UpdateItem")


def _attempts(gate: DynamoDBControlPlane, clock: _MutableClock) -> int:
    key = item_key(*attempts_key(_ENVIRONMENT, execution_period(clock.now())))
    item = gate._client.get_item(TableName=gate._table_name, Key=key, ConsistentRead=True)["Item"]
    return int(item["attempts"]["N"])


def _accepted_local_manifest() -> RawManifestRecord:
    return RawManifestRecord(
        tenant_id=_TENANT,
        manifest_id="manifest-trigger",
        manifest_key=f"raw/{_TENANT}/CNES_LOCAL/{_COMPETENCIA}/local-1/manifest.json",
        agent_id="agent-1",
        source_type="CNES_LOCAL",
        file_subtype="CNES_VINCULO",
        competencia=_COMPETENCIA,
        snapshot_mode="FULL",
        snapshot_id="local-1",
        base_snapshot_id=None,
        sequence=1,
        previous_manifest_sha256=None,
        manifest_sha256="a" * 64,
        created_at=_NOW,
    )


def test_identidade_divergente_nao_adquire_o_permit(  # noqa: PLR0913
    adapter: DynamoDBControlPlane,
    store: _FakeObjectStore,
    executor: _StepFunctions,
    gate: DynamoDBControlPlane,
    service: RunPlanningService,
) -> None:
    _planned(adapter, store)
    callbacks = ExecutionCallbacks(_foreign, noop_execution_started)
    foreign = _with_execution(service, callbacks=callbacks)

    with pytest.raises(ValueError, match="execution_permit_identity_mismatch"):
        foreign.launch(_TENANT, _RUN_ID)

    assert executor.calls == []
    assert _permit(gate) is None


def test_erro_ambiguo_na_reentrada_tardia_nao_libera(  # noqa: PLR0913
    adapter: DynamoDBControlPlane,
    store: _FakeObjectStore,
    executor: _StepFunctions,
    gate: DynamoDBControlPlane,
    service: RunPlanningService,
    clock: _MutableClock,
) -> None:
    production = _with_execution(service, dispatch_lease_seconds=3600)
    _planned(adapter, store)
    executor.start_error = ReadTimeoutError(endpoint_url=_ENDPOINT)
    with pytest.raises(ReadTimeoutError):
        production.launch(_TENANT, _RUN_ID)
    dispatch = _active(adapter)
    anchor = _held(gate).acquired_at
    clock.advance(timedelta(minutes=30))

    result = production.launch(_TENANT, _RUN_ID)
    assert result.deferred is DeferralReason.PERMIT_HELD

    assert _active(adapter).dispatch_id == dispatch.dispatch_id
    assert executor.calls == ["start", "probe"]
    assert (_held(gate).holder, _held(gate).acquired_at) == (_holder(dispatch), anchor)
    executor.statuses[f"exec-{dispatch.dispatch_id}"] = ExecutionStatus.RUNNING
    rival = _admission(gate, executor)
    assert rival.admit(_NEXT, clock.now()) == DispatchDeferred(DeferralReason.PERMIT_HELD)


def test_reentrada_sem_bind_com_fence_fechado_nao_inicia_execucao_nova(  # noqa: PLR0913
    adapter: DynamoDBControlPlane,
    store: _FakeObjectStore,
    executor: _StepFunctions,
    gate: DynamoDBControlPlane,
    service: RunPlanningService,
    clock: _MutableClock,
) -> None:
    production = _with_execution(service, dispatch_lease_seconds=3600)
    dispatch = _ambiguous_launch(adapter, store, executor, production)
    anchor = _held(gate).acquired_at
    clock.advance(timedelta(minutes=5))
    _close_fence(gate, clock)
    clock.advance(timedelta(minutes=1))

    results = production.recover(limit=10)

    assert [(result.run.state, result.execution_ref, result.deferred) for result in results] == [
        (RunState.PROCESSING, None, DeferralReason.PERMIT_HELD),
    ]
    assert (executor.calls.count("start"), executor.statuses) == (1, {})
    assert (_held(gate).holder, _held(gate).acquired_at) == (_holder(dispatch), anchor)
    clock.advance(anchor + _GRACE - clock.now())
    assert [result.deferred for result in production.recover(limit=10)] == [
        DeferralReason.PERMIT_HELD,
    ]
    assert _held(gate).holder == _holder(dispatch)


def test_reentrada_sem_reconciliador_nativo_mantem_claim_sem_reenviar(  # noqa: PLR0913
    adapter: DynamoDBControlPlane,
    store: _FakeObjectStore,
    executor: _StepFunctions,
    gate: DynamoDBControlPlane,
    service: RunPlanningService,
    clock: _MutableClock,
) -> None:
    production = _with_execution(service, dispatch_lease_seconds=3600)
    dispatch = _ambiguous_launch(adapter, store, executor, production)
    reference = f"exec-{dispatch.dispatch_id}"
    executor.statuses[reference] = ExecutionStatus.RUNNING
    _close_fence(gate, clock)
    clock.advance(timedelta(minutes=1))

    result = production.launch(_TENANT, _RUN_ID)

    assert (result.execution_ref, result.deferred) == (None, DeferralReason.PERMIT_HELD)
    assert executor.calls == ["start", "probe"]
    assert executor.statuses == {reference: ExecutionStatus.RUNNING}
    assert (_held(gate).holder, _held(gate).execution_ref) == (_holder(dispatch), None)


def test_erro_de_probe_num_run_nao_deixa_os_seguintes_em_waiting_inputs(  # noqa: PLR0913
    adapter: DynamoDBControlPlane,
    store: _FakeObjectStore,
    executor: _StepFunctions,
    service: RunPlanningService,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    for run_id in _WAITING_RUN_IDS:
        adapter.put_run(_run(state=RunState.WAITING_INPUTS, run_id=run_id))
    _seed_full_chain(adapter, store)
    monkeypatch.setattr(executor, "probe", _throttled)

    service.on_raw_manifest_accepted(_accepted_local_manifest())

    runs = [cast("Run", adapter.get_run(_TENANT, run_id)) for run_id in _WAITING_RUN_IDS]
    assert [run.state for run in runs] == [RunState.PROCESSING] * 3
    assert executor.calls == ["start"]
    failures = [
        record
        for record in caplog.records
        if record.getMessage().startswith("accepted_manifest_launch_failed")
    ]
    assert [record.getMessage() for record in failures] == [
        f"accepted_manifest_launch_failed tenant_id={_TENANT} run_id={run_id}"
        for run_id in _WAITING_RUN_IDS[1:]
    ]
    assert all(
        cast("Any", record.exc_info)[0] is ProcessorExecutionUnavailable for record in failures
    )


def test_reconcile_abre_a_passada_da_api_antes_de_listar_os_runs(
    adapter: DynamoDBControlPlane,
    store: _FakeObjectStore,
    service: RunPlanningService,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    recorder = _AdmissionRecorder()
    list_recoverable_runs = adapter.list_recoverable_runs

    def _list(now: datetime, limit: int) -> tuple[Run, ...]:
        recorder.calls.append("list")
        return list_recoverable_runs(now, limit)

    monkeypatch.setattr(adapter, "list_recoverable_runs", _list)
    adapter.put_run(_run(state=RunState.WAITING_INPUTS))
    _seed_full_chain(adapter, store)

    _with_execution(service, admission=recorder).recover(limit=10)

    assert recorder.calls == ["reconcile", "list", "admit", "confirm"]


def test_recover_libera_o_permit_da_execucao_encerrada_com_fence_fechado(  # noqa: PLR0913
    adapter: DynamoDBControlPlane,
    store: _FakeObjectStore,
    executor: _StepFunctions,
    gate: DynamoDBControlPlane,
    service: RunPlanningService,
    clock: _MutableClock,
) -> None:
    _waiting_with_closed_fence(adapter, store, gate, clock)
    executor.statuses[_ORPHAN_REF] = ExecutionStatus.SUCCEEDED

    results = service.recover(limit=10)

    assert [(result.run.state, result.deferred) for result in results] == _FENCE_DEFERRED
    assert executor.calls == ["probe"]
    assert _permit(gate) is None


def test_erro_do_reconcile_falha_o_recover_da_api_depois_de_lancar_os_runs(  # noqa: PLR0913
    adapter: DynamoDBControlPlane,
    store: _FakeObjectStore,
    executor: _StepFunctions,
    gate: DynamoDBControlPlane,
    service: RunPlanningService,
    clock: _MutableClock,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    _waiting_with_closed_fence(adapter, store, gate, clock)
    monkeypatch.setattr(executor, "probe", _throttled)

    with pytest.raises(ProcessorExecutionUnavailable, match="ThrottlingException"):
        service.recover(limit=10)

    assert cast("Run", adapter.get_run(_TENANT, _RUN_ID)).state is RunState.PROCESSING
    assert _active(adapter).state is DispatchState.RESERVED
    assert _held(gate).holder == _ORPHAN
    assert "unit_permit_reconcile_failed" in caplog.text


def test_dispatch_desabilitado_nao_liquida_a_unidade_reivindicada(
    adapter: DynamoDBControlPlane,
    store: _FakeObjectStore,
    service: RunPlanningService,
    clock: _MutableClock,
) -> None:
    _planned(adapter, store)
    _cancel_requested_with_claimed_unit(adapter, service, clock)
    recorder = _AdmissionRecorder()
    plan_only = RunPlanningService(
        service._dependencies,
        replace(service._execution, admission=recorder),
        service._clock,
        dispatch_enabled=False,
    )

    assert plan_only.launch(_TENANT, _RUN_ID).run.state is RunState.CANCELED
    assert recorder.calls == []


def test_dispatch_desabilitado_nao_reconcilia_o_gate(service: RunPlanningService) -> None:
    recorder = _AdmissionRecorder()
    plan_only = RunPlanningService(
        service._dependencies,
        replace(service._execution, admission=recorder),
        service._clock,
        dispatch_enabled=False,
    )

    assert plan_only.recover(limit=10) == ()
    assert recorder.calls == []


def test_cancelamento_sem_gate_nao_rele_as_unidades(  # noqa: PLR0913
    adapter: DynamoDBControlPlane,
    store: _FakeObjectStore,
    service: RunPlanningService,
    clock: _MutableClock,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    ungated = _with_execution(service, admission=UNGATED_ADMISSION)
    _planned(adapter, store)
    _cancel_requested_with_claimed_unit(adapter, ungated, clock)
    reads: list[str] = []
    list_run_units = adapter.list_run_units

    def _list(tenant_id: TenantId, run_id: str) -> tuple[RunUnit, ...]:
        reads.append(run_id)
        return list_run_units(tenant_id, run_id)

    monkeypatch.setattr(adapter, "list_run_units", _list)

    assert ungated.launch(_TENANT, _RUN_ID).run.state is RunState.CANCELED
    assert reads == []


@pytest.mark.parametrize("caller", _CALLERS, ids=["inicial", "recovery"])
def test_quota_esgotada_nao_chama_executor(  # noqa: PLR0913
    adapter: DynamoDBControlPlane,
    store: _FakeObjectStore,
    executor: _StepFunctions,
    gate: DynamoDBControlPlane,
    service: RunPlanningService,
    clock: _MutableClock,
    caller: _Caller,
) -> None:
    _planned(adapter, store)
    _exhaust(gate, clock)

    result = caller(service)()

    assert (result.execution_ref, result.deferred) == (None, _QUOTA_DEFERRED)
    assert (executor.calls, executor.started) == ([], [])
    assert _active(adapter).state is DispatchState.RESERVED
    assert _attempts(gate, clock) == 200


@pytest.mark.parametrize("caller", _CALLERS, ids=["inicial", "recovery"])
def test_quota_esgotada_libera_permit_de_unidade(  # noqa: PLR0913
    adapter: DynamoDBControlPlane,
    store: _FakeObjectStore,
    gate: DynamoDBControlPlane,
    service: RunPlanningService,
    clock: _MutableClock,
    caller: _Caller,
) -> None:
    _planned(adapter, store)
    _exhaust(gate, clock)

    caller(service)()

    assert (_permit(gate), _next_acquire(gate, clock)) == (None, AcquisitionStatus.ACQUIRED)
    assert _held(gate).token == 2


@pytest.mark.parametrize("caller", _CALLERS, ids=["inicial", "recovery"])
def test_task_hours_fora_do_caminho_de_decisao(  # noqa: PLR0913
    adapter: DynamoDBControlPlane,
    store: _FakeObjectStore,
    executor: _StepFunctions,
    gate: DynamoDBControlPlane,
    service: RunPlanningService,
    clock: _MutableClock,
    caller: _Caller,
) -> None:
    _planned(adapter, store)
    run_pass = caller(service)
    first = run_pass()
    # The execution held its task for 101 hours, past the 100 task-hour monitoring budget.
    clock.advance(timedelta(hours=101))
    executor.set_status(cast("str", first.execution_ref), ExecutionStatus.FAILED)

    retry = run_pass()

    current = _active(adapter)
    assert (retry.execution_ref, retry.deferred) == (f"exec-{current.dispatch_id}", None)
    assert current.generation == 2
    assert executor.calls.count("start") == 2
    assert executor.calls.count("probe") == 1
    assert _attempts(gate, clock) == 2


@pytest.mark.parametrize(
    "recover",
    [RunPlanningService.recover, lambda service: _coordinator(service).recover()],
    ids=["api", "processor"],
)
def test_reconcile_sem_cas_nativo_mantem_permit_preso_por_erro_na_quota(  # noqa: PLR0913
    adapter: DynamoDBControlPlane,
    store: _FakeObjectStore,
    executor: _StepFunctions,
    gate: DynamoDBControlPlane,
    service: RunPlanningService,
    clock: _MutableClock,
    monkeypatch: pytest.MonkeyPatch,
    recover: Callable[[RunPlanningService], tuple[Any, ...]],
) -> None:
    production = _with_execution(service, dispatch_lease_seconds=3600)
    _planned(adapter, store)
    _exhaust(gate, clock)
    monkeypatch.setattr(gate._client, "update_item", _throttled_write)
    with pytest.raises(ClientError, match="ThrottlingException"):
        production.launch(_TENANT, _RUN_ID)
    monkeypatch.undo()
    assert _held(gate).holder == _holder(_active(adapter))
    clock.advance(timedelta(minutes=30))

    results = recover(production)

    assert [result.deferred for result in results] == [_QUOTA_DEFERRED]
    assert _permit(gate) is not None
    assert executor.calls == ["probe"]
