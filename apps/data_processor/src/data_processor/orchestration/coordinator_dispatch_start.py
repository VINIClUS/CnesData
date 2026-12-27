"""Reserve, start and bind the dispatch owned by the pipeline coordinator."""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING, cast

from cnes_domain.control_plane import (
    BindRunDispatch,
    Conflict,
    ControlPlaneErrorCode,
    DispatchOutcome,
    DispatchState,
    FinishRunDispatch,
    ReserveRunDispatch,
    RunState,
)
from cnes_domain.environment_gate import UNGATED_ADMISSION, DeferralReason, DispatchDeferred
from cnes_domain.execution import ExecutionStatus
from cnes_domain.orchestration import (
    FailedStart,
    RunPlan,
    StartAdmission,
    bind_started_dispatch,
    claim_dispatch_start,
    compensate_failed_start,
    completed_before_bind,
    dispatch_holder,
    execute_dispatch_start,
    execution_request,
    logical_wave_id,
    ready_units,
    record_refused_start,
)

if TYPE_CHECKING:
    from datetime import datetime

    from cnes_domain.control_plane import RunDispatch
    from cnes_domain.environment_gate import PermitHolder
    from cnes_domain.execution import (
        ExecutionPermit,
        ExecutionPolicyConfig,
        ProcessorExecutorPort,
        StartRunExecution,
    )
    from cnes_domain.ports import ControlPlanePort

_TERMINAL_RUN_STATES = frozenset(
    {
        RunState.PUBLISHED,
        RunState.PUBLISHED_DEGRADED,
        RunState.FAILED,
        RunState.CANCELED,
    }
)
_STATUS_OUTCOME = {
    ExecutionStatus.SUCCEEDED: DispatchOutcome.SUCCEEDED,
    ExecutionStatus.FAILED: DispatchOutcome.FAILED,
    ExecutionStatus.CANCELED: DispatchOutcome.CANCELED,
}
logger = logging.getLogger(__name__)


def _reserve_next_wave(
    control_plane: ControlPlanePort, plan: RunPlan, execution: ExecutionPolicyConfig, now: datetime
) -> RunDispatch | None:
    ready = ready_units(plan, now)
    if not ready:
        return None
    wave_id = logical_wave_id(ready)
    unit_ids = tuple(sorted(unit.unit_id for unit in ready))
    return control_plane.reserve_run_dispatch(
        ReserveRunDispatch(
            tenant_id=plan.run.tenant_id,
            run_id=plan.run.run_id,
            wave_id=wave_id,
            unit_ids=unit_ids,
            now=now,
            lease_seconds=execution.dispatch_lease_seconds,
        )
    )


def _settle_started(  # noqa: PLR0913
    control_plane: ControlPlanePort,
    executor: ProcessorExecutorPort,
    plan: RunPlan,
    dispatch: RunDispatch,
    now: datetime,
) -> RunDispatch | None:
    try:
        status = executor.status(cast("str", dispatch.execution_ref))
    except ValueError as error:
        if "execution_ref=unknown" not in str(error):
            raise
        logger.warning(
            "execution_lost tenant_id=%s run_id=%s execution_ref=%s",
            plan.run.tenant_id,
            plan.run.run_id,
            dispatch.execution_ref,
        )
        status = ExecutionStatus.FAILED
    if status is ExecutionStatus.RUNNING:
        return dispatch
    control_plane.finish_run_dispatch(
        FinishRunDispatch(
            tenant_id=plan.run.tenant_id,
            run_id=plan.run.run_id,
            dispatch_id=dispatch.dispatch_id,
            outcome=_STATUS_OUTCOME[status],
            finished_at=now,
            claim=dispatch.start_claim,
        )
    )
    return None


def _prepare_start(
    execution: ExecutionPolicyConfig,
    plan: RunPlan,
    dispatch: RunDispatch,
) -> tuple[StartRunExecution, PermitHolder, ExecutionPermit]:
    requested_limit = min(len(dispatch.unit_ids), execution.deployment_limit)
    permit = execution.callbacks.policy(plan.run, dispatch, requested_limit)
    if permit.tenant_id != plan.run.tenant_id or permit.run_id != plan.run.run_id:
        raise ValueError("execution_permit_identity_mismatch")
    request = execution_request(plan, dispatch, permit.max_concurrency)
    return request, dispatch_holder(dispatch, request), permit


def _bind_dispatch(
    control_plane: ControlPlanePort,
    command: BindRunDispatch,
    unit_ids: tuple[str, ...],
) -> RunDispatch | None:
    try:
        return bind_started_dispatch(control_plane, command)
    except Conflict as error:
        if error.code != ControlPlaneErrorCode.PARENT_NOT_PROCESSING:
            raise
        if not completed_before_bind(control_plane, command, unit_ids):
            raise
    return None


def _start_and_bind(  # noqa: PLR0913
    control_plane: ControlPlanePort,
    executor: ProcessorExecutorPort,
    execution: ExecutionPolicyConfig,
    plan: RunPlan,
    dispatch: RunDispatch,
    now: datetime,
) -> str | DispatchDeferred:
    request, holder, permit = _prepare_start(execution, plan, dispatch)
    admission = execution.admission.admit(holder, now)
    if isinstance(admission, DispatchDeferred):
        return admission
    attempt = StartAdmission(admission, now, execution.dispatch_lease_seconds)
    claim = claim_dispatch_start(control_plane, dispatch, request, attempt)
    if isinstance(claim, DispatchDeferred):
        execution.admission.settle(holder, now)
        return claim
    try:
        execution_ref = execute_dispatch_start(executor, request, claim)
    except Exception as error:
        record_refused_start(control_plane, attempt.refuse(dispatch, claim), error)
        execution.admission.settle(holder, now)
        raise
    bind_command = attempt.bind(dispatch, execution_ref, claim)
    bound: RunDispatch | None = None
    try:
        bound = _bind_dispatch(control_plane, bind_command, dispatch.unit_ids)
        execution.admission.confirm(admission, execution_ref, now)
        execution.callbacks.started(plan.run, request, execution_ref, permit)
    except Exception:
        failure = FailedStart(dispatch, bind_command, attempt.cancel(dispatch, claim), bound)
        compensate_failed_start(control_plane, executor, failure)
        execution.admission.settle(holder, now)
        raise
    if completed_before_bind(control_plane, bind_command, dispatch.unit_ids):
        execution.admission.settle(holder, now)
    return execution_ref if bound is None else cast("str", bound.execution_ref)


def _dispatch_protocol(  # noqa: PLR0913
    control_plane: ControlPlanePort,
    executor: ProcessorExecutorPort,
    execution: ExecutionPolicyConfig,
    plan: RunPlan,
    now: datetime,
) -> str | DispatchDeferred | None:
    active = control_plane.get_active_run_dispatch(plan.run.tenant_id, plan.run.run_id)
    if active is not None and active.state is DispatchState.STARTING:
        return DispatchDeferred(DeferralReason.PERMIT_HELD)
    if active is not None and active.state is DispatchState.STARTED:
        if _settle_started(control_plane, executor, plan, active, now) is not None:
            return active.execution_ref
        execution.admission.settle(dispatch_holder(active), now)
        active = None
    if active is None:
        active = _reserve_next_wave(control_plane, plan, execution, now)
        if active is None:
            return None
    outcome = _start_and_bind(control_plane, executor, execution, plan, active, now)
    current = control_plane.get_run(plan.run.tenant_id, plan.run.run_id)
    if (
        current is not None
        and current.state in _TERMINAL_RUN_STATES
        and execution.admission is not UNGATED_ADMISSION
    ):
        execution.admission.reconcile(now)
    return outcome


__all__ = ["_dispatch_protocol", "_start_and_bind"]
