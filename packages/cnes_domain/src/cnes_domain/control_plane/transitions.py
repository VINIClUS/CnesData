"""Legal control-plane state transitions."""

from enum import StrEnum

import icontract

from cnes_domain.control_plane.dispatch_start import DispatchStartClaim
from cnes_domain.control_plane.entities import Job, Run, RunDispatch, RunUnit
from cnes_domain.control_plane.enums import (
    DispatchOutcome,
    JobState,
    RunStage,
    RunState,
    RunUnitState,
)
from cnes_domain.control_plane.errors import ControlPlaneErrorCode as ErrorCode
from cnes_domain.control_plane.errors import InvalidTransition

_JOB_TRANSITIONS = {
    JobState.PENDING: {JobState.LEASED},
    JobState.LEASED: {
        JobState.SUCCEEDED,
        JobState.FAILED_RETRYABLE,
        JobState.FAILED_FINAL,
        JobState.CANCEL_REQUESTED,
    },
    JobState.FAILED_RETRYABLE: {JobState.LEASED},
    JobState.CANCEL_REQUESTED: {JobState.CANCELED},
}

_RUN_TRANSITIONS = {
    RunState.PLANNED: {
        RunState.WAITING_INPUTS,
        RunState.PROCESSING,
        RunState.CANCEL_REQUESTED,
    },
    RunState.WAITING_INPUTS: {
        RunState.PROCESSING,
        RunState.FAILED,
        RunState.CANCEL_REQUESTED,
    },
    RunState.PROCESSING: {
        RunState.PUBLISHING,
        RunState.FAILED,
        RunState.CANCEL_REQUESTED,
    },
    RunState.PUBLISHING: {
        RunState.PUBLISHED,
        RunState.PUBLISHED_DEGRADED,
        RunState.FAILED,
    },
    RunState.CANCEL_REQUESTED: {RunState.CANCELED},
}

_UNIT_TRANSITIONS = {
    RunUnitState.PENDING: {RunUnitState.LEASED},
    RunUnitState.LEASED: {
        RunUnitState.SUCCEEDED,
        RunUnitState.SUCCEEDED_DEGRADED,
        RunUnitState.FAILED_RETRYABLE,
        RunUnitState.FAILED_FINAL,
    },
    RunUnitState.FAILED_RETRYABLE: {RunUnitState.LEASED},
}

_UNIT_NONTERMINAL = {
    RunUnitState.PENDING,
    RunUnitState.LEASED,
    RunUnitState.FAILED_RETRYABLE,
}


def _transition_error(old_state: object, new_state: object) -> InvalidTransition:
    return InvalidTransition(f"transition={old_state}->{new_state}")


def _changes_state(old: StrEnum, new: StrEnum, result: bool) -> bool:
    return not result or old is not new


def _job_never_back_to_pending(new: JobState, result: bool) -> bool:
    return not result or new is not JobState.PENDING


def _run_never_back_to_planned(new: RunState, result: bool) -> bool:
    return not result or new is not RunState.PLANNED


def _unit_never_back_to_pending(new: RunUnitState, result: bool) -> bool:
    return not result or new is not RunUnitState.PENDING


def _unit_terminal_is_final(old: RunUnitState, result: bool) -> bool:
    return not result or old in _UNIT_NONTERMINAL


def _job_edge(old: JobState, new: JobState) -> bool:
    return new in _JOB_TRANSITIONS.get(old, set())


def _run_edge(old: RunState, new: RunState) -> bool:
    return new in _RUN_TRANSITIONS.get(old, set())


def _unit_edge(old: RunUnitState, new: RunUnitState) -> bool:
    if new is RunUnitState.CANCELED:
        return old in _UNIT_NONTERMINAL
    return new in _UNIT_TRANSITIONS.get(old, set())


# Contracts applied by call, not as decorators: mutmut skips decorated functions.
_legal_job_edge = icontract.ensure(_changes_state)(
    icontract.ensure(_job_never_back_to_pending)(_job_edge)
)
_legal_run_edge = icontract.ensure(_changes_state)(
    icontract.ensure(_run_never_back_to_planned)(_run_edge)
)
_legal_unit_edge = icontract.ensure(_changes_state)(
    icontract.ensure(_unit_terminal_is_final)(
        icontract.ensure(_unit_never_back_to_pending)(_unit_edge)
    )
)


def transition_job(job: Job, new_state: JobState) -> Job:
    if not _legal_job_edge(job.state, new_state):
        raise _transition_error(job.state.value, new_state.value)
    return Job.model_validate(job.model_dump() | {"state": new_state})


def transition_run(run: Run, new_state: RunState) -> Run:
    if not _legal_run_edge(run.state, new_state):
        raise _transition_error(run.state.value, new_state.value)
    return Run.model_validate(run.model_dump() | {"state": new_state})


def _validate_parent(unit: RunUnit, parent_run: Run | None) -> Run:
    if parent_run is None:
        raise InvalidTransition(ErrorCode.PARENT_RUN_REQUIRED)
    if (unit.tenant_id, unit.run_id) != (parent_run.tenant_id, parent_run.run_id):
        raise InvalidTransition(ErrorCode.PARENT_RUN_MISMATCH)
    return parent_run


def _validate_degradation(unit: RunUnit, parent_run: Run | None) -> None:
    parent = _validate_parent(unit, parent_run)
    if unit.stage is not RunStage.NORMALIZE:
        raise InvalidTransition(ErrorCode.DEGRADED_NORMALIZE_REQUIRED)
    if not unit.error_code:
        raise InvalidTransition(ErrorCode.DEGRADED_ERROR_REQUIRED)
    if unit.output_manifests:
        raise InvalidTransition(ErrorCode.DEGRADED_OUTPUTS_FORBIDDEN)
    matching = (
        dependency
        for dependency in parent.dependencies
        if (dependency.source_type, dependency.file_subtype)
        == (unit.source_type, unit.file_subtype)
    )
    dependency = next(matching, None)
    if dependency is None or dependency.required:
        raise InvalidTransition(ErrorCode.OPTIONAL_DEPENDENCY_REQUIRED)


def _validate_cancellation(unit: RunUnit, parent_run: Run | None) -> None:
    parent = _validate_parent(unit, parent_run)
    if parent.state is not RunState.CANCEL_REQUESTED:
        raise InvalidTransition(ErrorCode.PARENT_RUN_NOT_CANCELING)


def transition_run_unit(
    unit: RunUnit,
    new_state: RunUnitState,
    parent_run: Run | None = None,
) -> RunUnit:
    if not _legal_unit_edge(unit.state, new_state):
        raise _transition_error(unit.state.value, new_state.value)
    if new_state is RunUnitState.CANCELED:
        _validate_cancellation(unit, parent_run)
    elif new_state is RunUnitState.SUCCEEDED_DEGRADED:
        _validate_degradation(unit, parent_run)
    return RunUnit.model_validate(unit.model_dump() | {"state": new_state})


def refused_start_claim(dispatch: RunDispatch) -> DispatchStartClaim | None:
    """Returns: Claim do último envio recusado da run, nesta geração ou numa anterior."""
    claim = dispatch.start_claim
    refused = (
        claim is not None
        and claim.dispatch_id == dispatch.dispatch_id
        and dispatch.execution_ref is None
        # A revocation or a compensation closes CANCELED with an execution that may exist.
        and dispatch.terminal_outcome is DispatchOutcome.FAILED
    )
    return claim if refused else dispatch.refused_claim
