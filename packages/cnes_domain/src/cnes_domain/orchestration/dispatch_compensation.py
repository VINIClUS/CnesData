"""Compensação do início: decide se a execução cujo registro falhou deve ser parada."""

from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import TYPE_CHECKING

from cnes_domain.control_plane import DispatchState, RunState, RunUnitState
from cnes_domain.execution import CancelRunExecution

if TYPE_CHECKING:
    from cnes_domain.control_plane import BindRunDispatch, FinishRunDispatch, RunDispatch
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
