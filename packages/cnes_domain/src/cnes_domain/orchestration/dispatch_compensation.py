"""Compensação do início que falhou e provas que permitem soltar o permit."""

from __future__ import annotations

import json
import logging
from dataclasses import dataclass
from typing import TYPE_CHECKING

from cnes_domain.control_plane import (
    Conflict,
    DispatchOutcome,
    DispatchStartClaim,
    DispatchState,
    FinishRunDispatch,
    RunState,
    RunUnitState,
)
from cnes_domain.environment_gate import REFUSED_START_STATE
from cnes_domain.execution import CancelRunExecution, ExecutionStartRefused

if TYPE_CHECKING:
    from datetime import datetime

    from cnes_domain.control_plane import BindRunDispatch, RefuseRunDispatchStart, RunDispatch
    from cnes_domain.environment_gate import ExecutionObservation, UnitPermit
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
    command: RefuseRunDispatchStart | None,
    error: Exception,
) -> None:
    """Marca no semáforo o envio recusado; erro ambíguo ou início sem claim não grava nada.

    Raises:
        Exception: Erro da gravação, sem tratamento.
    """
    if command is None or not isinstance(error, ExecutionStartRefused):
        return
    # The mark lives in the permit, not in the dispatch: closing the dispatch first would let the
    # run reserve its next generation over the only proof that the permit can be released.
    recorded = control_plane.refuse_run_dispatch_start(command)
    logger.warning(
        "dispatch_start_refused tenant_id=%s run_id=%s dispatch_id=%s error=%s recorded=%s",
        command.tenant_id,
        command.run_id,
        command.dispatch_id,
        error,
        recorded,
    )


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


def canceled_unsent(dispatch: RunDispatch) -> bool:
    """Returns: True se o dispatch encerrado foi cancelado sem que o envio fosse possível."""
    if dispatch.terminal_outcome is not DispatchOutcome.CANCELED:
        return False
    # The mark is only written over an unclaimed reservation, so it holds for any later permit of
    # the same dispatch: a late admission acquires a new token that the stored claim cannot name.
    if dispatch.canceled_before_send:
        return True
    # Billing revocation closes a reservation without a claim. The claim is written before any send
    # and is never erased, and a closed dispatch takes no new one: its absence proves no send.
    return dispatch.start_claim is None and dispatch.execution_ref is None


def claimed_by_earlier_permit(dispatch: RunDispatch, permit: UnitPermit) -> bool:
    """Returns: True se o único envio do dispatch encerrado coube a um permit já liberado."""
    claim = dispatch.start_claim
    # A late admission reacquires for a dispatch that already ran its course. The token only
    # advances after a release, and a claimed permit is only released once its execution ended or
    # was refused. A claim by the current token proves nothing: its send may still be in flight.
    return (
        dispatch.state is DispatchState.TERMINAL
        and claim is not None
        and claim.permit_token < permit.token
        and claim.generation == permit.generation
        and permit.start_state == DispatchState.RESERVED.value
        and permit.execution_ref is None
    )


def bindable_dispatch(control_plane: ControlPlanePort, permit: UnitPermit) -> RunDispatch | None:
    """Returns: Dispatch do dono cuja execução viva pode ser vinculada a este permit."""
    dispatch = permit_dispatch(control_plane, permit)
    if dispatch is None or dispatch.dispatch_id != permit.holder.dispatch_id:
        return None
    # DescribeExecution lags: an ended execution may still read as running, and binding it here
    # would turn an unclaimed permit into one that nothing can release.
    return None if claimed_by_earlier_permit(dispatch, permit) else dispatch


def unsent_evidence(control_plane: ControlPlanePort, permit: UnitPermit) -> dict[str, object]:
    """Returns: Dispatch cancelado antes do envio, ou o da geração que superou o permit."""
    dispatch = permit_dispatch(control_plane, permit)
    name = "superseded_by" if supersedes(dispatch, permit) else "cancellation"
    return {name: dispatch.model_dump(mode="json") if dispatch else None}


def release_evidence(
    permit: UnitPermit, observation: ExecutionObservation, now: datetime, resolution: str
) -> dict[str, object]:
    """Returns: Identidade do permit e observação do probe que justificam a liberação."""
    observed_at = now.isoformat().replace("+00:00", "Z")
    return {
        "dispatch_id": permit.holder.dispatch_id,
        "tenant_id": permit.holder.tenant_id,
        "run_id": permit.holder.run_id,
        "token": permit.token,
        "generation": permit.generation,
        "request_sha256": permit.request_sha256,
        "execution_ref": observation.execution_ref,
        "resolution": resolution,
        "observed_at": observed_at,
        "send_disabled_at": observed_at,
        "observation": json.loads(observation.evidence) if observation.evidence else None,
    }


def close_refused_start(control_plane: ControlPlanePort, permit: UnitPermit, now: datetime) -> bool:
    """Fecha FAILED o dispatch do permit marcado como recusado, se ainda estiver aberto.

    Returns: True se a marca prova que o permit pode sair; False mantém o permit.
    """
    if permit.start_state != REFUSED_START_STATE or permit.execution_ref is not None:
        return False
    dispatch = permit_dispatch(control_plane, permit)
    if dispatch is None or dispatch.dispatch_id != permit.holder.dispatch_id:
        return True
    claim = dispatch.start_claim
    if dispatch.execution_ref is not None or claim is None or claim.permit_token != permit.token:
        return False
    if dispatch.state is DispatchState.TERMINAL:
        return True
    try:
        control_plane.finish_run_dispatch(
            FinishRunDispatch(
                tenant_id=dispatch.tenant_id,
                run_id=dispatch.run_id,
                dispatch_id=dispatch.dispatch_id,
                outcome=DispatchOutcome.FAILED,
                finished_at=now,
                claim=claim,
            )
        )
    except Conflict:
        # Another writer closed it after the read: the mark stays, and the next pass releases.
        return False
    return True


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
