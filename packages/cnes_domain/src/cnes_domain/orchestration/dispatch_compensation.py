"""Falha do início: para a execução não registrada ou fecha o dispatch do envio recusado."""

from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import TYPE_CHECKING

from cnes_domain.control_plane import (
    DispatchStartClaim,
    DispatchState,
    RunState,
    RunUnitState,
    refused_start_claim,
)
from cnes_domain.execution import CancelRunExecution, ExecutionStartRefused

if TYPE_CHECKING:
    from cnes_domain.control_plane import BindRunDispatch, FinishRunDispatch, RunDispatch
    from cnes_domain.environment_gate import UnitPermit
    from cnes_domain.execution import ProcessorExecutorPort
    from cnes_domain.ports import ControlPlanePort

_ENDED_RUN_STATES = frozenset(
    {
        RunState.PUBLISHING,
        RunState.PUBLISHED,
        RunState.PUBLISHED_DEGRADED,
        RunState.FAILED,
        RunState.CANCELED,
    }
)
_COMPLETED_UNIT_STATES = frozenset(
    {
        RunUnitState.SUCCEEDED,
        RunUnitState.SUCCEEDED_DEGRADED,
        RunUnitState.FAILED_FINAL,
    }
)
_OPEN_DISPATCH_STATES = frozenset(
    {DispatchState.RESERVED, DispatchState.STARTING, DispatchState.STARTED}
)
logger = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class FailedStart:
    """Início cuja execução foi enviada, mas cujo registro falhou; `bound` None: sem bind."""

    dispatch: RunDispatch
    bind: BindRunDispatch
    finish: FinishRunDispatch
    bound: RunDispatch | None


def completed_before_bind(
    control_plane: ControlPlanePort,
    command: BindRunDispatch,
    unit_ids: tuple[str, ...],
) -> bool:
    """Returns: True se a run já saiu de PROCESSING e toda a onda deste dispatch terminou."""
    run = control_plane.get_run(command.tenant_id, command.run_id)
    if run is None or run.state not in _ENDED_RUN_STATES:
        return False
    return _wave_completed(control_plane, command, unit_ids)


def _wave_completed(
    control_plane: ControlPlanePort, command: BindRunDispatch, unit_ids: tuple[str, ...]
) -> bool:
    dispatch = control_plane.get_run_dispatch(command.tenant_id, command.run_id)
    if dispatch is None or dispatch.dispatch_id != command.dispatch_id:
        return False
    if dispatch.state not in _OPEN_DISPATCH_STATES:
        return False
    if dispatch.unit_ids != unit_ids or dispatch.start_claim != command.claim:
        return False
    if dispatch.state is DispatchState.STARTED and dispatch.execution_ref != command.execution_ref:
        return False
    units = control_plane.list_run_units(command.tenant_id, command.run_id)
    dispatched = [unit for unit in units if unit.dispatch_id == command.dispatch_id]
    return (
        bool(unit_ids)
        and {unit.unit_id for unit in dispatched} == set(unit_ids)
        and all(unit.state in _COMPLETED_UNIT_STATES for unit in dispatched)
    )


def compensate_failed_start(
    control_plane: ControlPlanePort,
    executor: ProcessorExecutorPort,
    failure: FailedStart,
) -> None:
    """Para a execução e fecha o dispatch CANCELED, salvo onda concluída ou bind já gravado.

    Raises:
        Exception: Erro de leitura, do cancelamento ou do fechamento, sem tratamento.
    """
    bind = failure.bind
    if _finished_its_wave(control_plane, failure):
        return
    stored = control_plane.get_run_dispatch(bind.tenant_id, bind.run_id)
    if failure.bound is None and stored is not None and _is_bound(stored, bind):
        if stored.execution_ref != bind.execution_ref:
            _cancel_execution(executor, bind)
        return
    # An execution whose bind or started callback failed must not outlive its dispatch:
    # finishing it CANCELED makes the next resume reserve generation+1 instead of a replay.
    logger.warning(
        "dispatch_start_compensated tenant_id=%s run_id=%s dispatch_id=%s",
        bind.tenant_id,
        bind.run_id,
        bind.dispatch_id,
    )
    _cancel_execution(executor, bind)
    control_plane.finish_run_dispatch(failure.finish)


def _finished_its_wave(control_plane: ControlPlanePort, failure: FailedStart) -> bool:
    # With the bind recorded, a finished wave of a Run still in PROCESSING is kept too: the next
    # pass settles the dispatch and opens the next wave. A Run being canceled is compensated.
    bind, unit_ids = failure.bind, failure.dispatch.unit_ids
    if failure.bound is None:
        return completed_before_bind(control_plane, bind, unit_ids)
    run = control_plane.get_run(bind.tenant_id, bind.run_id)
    if run is None or run.state is RunState.CANCEL_REQUESTED:
        return False
    return _wave_completed(control_plane, bind, unit_ids)


def record_refused_start(
    control_plane: ControlPlanePort,
    finish: FinishRunDispatch,
    error: Exception,
) -> None:
    """Fecha FAILED o dispatch reivindicado cujo envio foi recusado; erro ambíguo não grava nada.

    Raises:
        Exception: Erro do fechamento, sem tratamento.
    """
    if finish.claim is None or not isinstance(error, ExecutionStartRefused):
        return
    logger.warning(
        "dispatch_start_refused tenant_id=%s run_id=%s dispatch_id=%s error=%s",
        finish.tenant_id,
        finish.run_id,
        finish.dispatch_id,
        error,
    )
    control_plane.finish_run_dispatch(finish)


def permit_dispatch(control_plane: ControlPlanePort, permit: UnitPermit) -> RunDispatch | None:
    """Returns: Dispatch gravado na run do dono do permit, de qualquer geração."""
    return control_plane.get_run_dispatch(permit.holder.tenant_id, permit.holder.run_id)


def reserved_claim(
    dispatch: RunDispatch, permit: UnitPermit, request_sha256: str
) -> DispatchStartClaim:
    """Returns: Claim que cancela a reserva do dispatch dono do permit antes do envio."""
    return DispatchStartClaim(
        dispatch_id=dispatch.dispatch_id,
        generation=dispatch.generation,
        permit_token=permit.token,
        fence_version=permit.fence_version or 0,
        request_sha256=request_sha256,
        promotion_id=permit.canary_promotion_id,
    )


def supersedes(dispatch: RunDispatch | None, permit: UnitPermit) -> bool:
    """Returns: True se a run já abriu uma geração posterior à do dono do permit."""
    return (
        dispatch is not None
        and permit.generation is not None
        and dispatch.dispatch_id != permit.holder.dispatch_id
        and dispatch.generation > permit.generation
    )


def unsent_evidence(control_plane: ControlPlanePort, permit: UnitPermit) -> dict[str, object]:
    """Returns: Dispatch cancelado antes do envio, ou o da geração que superou o permit."""
    dispatch = permit_dispatch(control_plane, permit)
    name = "superseded_by" if supersedes(dispatch, permit) else "cancellation"
    return {name: dispatch.model_dump(mode="json") if dispatch else None}


def start_was_refused(control_plane: ControlPlanePort, permit: UnitPermit) -> bool:
    """Returns: True se o envio deste permit foi recusado, mesmo com a run em outra geração."""
    if permit.start_state != DispatchState.STARTING or permit.execution_ref is not None:
        return False
    dispatch = permit_dispatch(control_plane, permit)
    claim = refused_start_claim(dispatch) if dispatch is not None else None
    return claim is not None and (
        claim.dispatch_id,
        claim.permit_token,
        claim.generation,
        claim.request_sha256,
    ) == (permit.holder.dispatch_id, permit.token, permit.generation, permit.request_sha256)


def _is_bound(stored: RunDispatch, bind: BindRunDispatch) -> bool:
    return stored.dispatch_id == bind.dispatch_id and stored.state is DispatchState.STARTED


def _cancel_execution(executor: ProcessorExecutorPort, bind: BindRunDispatch) -> None:
    executor.cancel(
        CancelRunExecution(
            tenant_id=bind.tenant_id,
            run_id=bind.run_id,
            execution_ref=bind.execution_ref,
        )
    )
