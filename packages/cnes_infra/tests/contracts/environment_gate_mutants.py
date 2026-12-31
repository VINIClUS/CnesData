"""Um mutante por caso do contrato do gate: um defeito plausível que só aquele caso mata."""

from __future__ import annotations

from dataclasses import replace
from typing import TYPE_CHECKING, Any, Final

from cnes_domain.environment_gate.gate import (
    AcquisitionStatus,
    FenceState,
    PermitAcquisition,
    PromotionFence,
    reanchor_permit,
    release_permit,
)
from packages.cnes_infra.tests.contracts.environment_gate_memory import MemoryEnvironmentGate

if TYPE_CHECKING:
    from collections.abc import Callable

    type _Operation = Callable[[MemoryEnvironmentGate, Any], Any]

_BASE: Final = MemoryEnvironmentGate
_ACQUIRED: Final = AcquisitionStatus.ACQUIRED


def _reissued(gate: MemoryEnvironmentGate, **changes: Any) -> PermitAcquisition:
    assert gate.permit is not None
    gate.permit = replace(gate.permit, **changes)
    return PermitAcquisition(_ACQUIRED, gate.permit)


def _first_legacy_returns_stale_lease(gate: MemoryEnvironmentGate, command: Any) -> Any:
    first = gate.tokens == 0
    acquisition = _BASE.acquire_unit_permit(gate, command)
    legacy = command.holder.generation is None and command.canary_promotion_id is None
    permit = acquisition.permit
    if not (first and legacy and acquisition.status is _ACQUIRED) or permit is None:
        return acquisition
    return PermitAcquisition(_ACQUIRED, replace(permit, lease_until=command.now))


def _first_native_drops_request(gate: MemoryEnvironmentGate, command: Any) -> Any:
    first = gate.tokens == 0
    acquisition = _BASE.acquire_unit_permit(gate, command)
    native = command.holder.generation is not None and command.canary_promotion_id is None
    if first and native and acquisition.status is _ACQUIRED:
        return _reissued(gate, request_sha256=None)
    return acquisition


def _fence_closed_before_reentry(gate: MemoryEnvironmentGate, command: Any) -> Any:
    fence = gate.fence
    if fence.state is FenceState.CLOSED and command.canary_promotion_id != fence.promotion_id:
        return PermitAcquisition(AcquisitionStatus.FENCE_CLOSED, gate.permit)
    return _BASE.acquire_unit_permit(gate, command)


def _expired_lease_is_taken_over(gate: MemoryEnvironmentGate, command: Any) -> Any:
    permit = gate.permit
    if permit is not None and permit.holder != command.holder:
        gate.permit = None if permit.lease_until <= command.now else permit
    return _BASE.acquire_unit_permit(gate, command)


def _legacy_permit_drops_canary(gate: MemoryEnvironmentGate, command: Any) -> Any:
    acquisition = _BASE.acquire_unit_permit(gate, command)
    legacy = command.holder.generation is None and command.canary_promotion_id is not None
    if legacy and acquisition.status is _ACQUIRED:
        return _reissued(gate, canary_promotion_id=None)
    return acquisition


def _native_through_closed_fence_drops_canary(gate: MemoryEnvironmentGate, command: Any) -> Any:
    closed = gate.fence.state is FenceState.CLOSED
    acquisition = _BASE.acquire_unit_permit(gate, command)
    if closed and command.holder.generation is not None and acquisition.status is _ACQUIRED:
        return _reissued(gate, canary_promotion_id=None)
    return acquisition


def _native_canary_ignores_closed_fence(gate: MemoryEnvironmentGate, command: Any) -> Any:
    fence = gate.fence
    native = command.holder.generation is not None and command.canary_promotion_id is not None
    if native and fence.state is FenceState.CLOSED:
        gate.fence = replace(fence, state=FenceState.OPEN)
    try:
        return _BASE.acquire_unit_permit(gate, command)
    finally:
        gate.fence = fence


def _bind_accepts_stale_token(gate: MemoryEnvironmentGate, command: Any) -> Any:
    permit = gate.permit
    if permit is not None and command.token < permit.token:
        command = replace(command, token=permit.token)
    return _BASE.bind_unit_permit(gate, command)


def _bind_overwrites_execution(gate: MemoryEnvironmentGate, command: Any) -> Any:
    permit = gate.permit
    if permit is not None and permit.token == command.token:
        gate.permit = replace(permit, execution_ref=None)
    return _BASE.bind_unit_permit(gate, command)


def _bind_keeps_starting(gate: MemoryEnvironmentGate, command: Any) -> Any:
    before = gate.permit
    bound = _BASE.bind_unit_permit(gate, command)
    if bound and before is not None and before.start_state == "STARTING":
        assert gate.permit is not None
        gate.permit = replace(gate.permit, start_state="STARTING")
    return bound


def _renew_ignores_token(gate: MemoryEnvironmentGate, command: Any) -> Any:
    if gate.permit is not None:
        command = replace(command, token=gate.permit.token)
    return _BASE.renew_unit_permit(gate, command)


def _reanchor_moves_back(gate: MemoryEnvironmentGate, command: Any) -> Any:
    permit = gate.permit
    if permit is None or command.now >= permit.acquired_at:
        return _BASE.reanchor_unit_permit(gate, command)
    later = replace(command, now=permit.acquired_at)
    applied = reanchor_permit(permit, later)
    gate.permit = permit if applied is None else replace(applied, acquired_at=command.now)
    return applied is not None


def _reanchor_ignores_start(gate: MemoryEnvironmentGate, command: Any) -> Any:
    permit = gate.permit
    if permit is None:
        return False
    applied = reanchor_permit(replace(permit, start_state=None), command)
    if applied is None:
        return False
    gate.permit = replace(applied, start_state=permit.start_state)
    return True


def _release_without_permit_succeeds(gate: MemoryEnvironmentGate, command: Any) -> Any:
    return gate.permit is None or _BASE.release_unit_permit(gate, command)


def _release_as(gate: MemoryEnvironmentGate, command: Any, **view: Any) -> bool:
    assert gate.permit is not None
    if not release_permit(replace(gate.permit, **view), command):
        return False
    gate.permit = None
    return True


def _anchored_release_ignores_bind(gate: MemoryEnvironmentGate, command: Any) -> Any:
    permit = gate.permit
    if command.anchor is None or permit is None or permit.execution_ref is None:
        return _BASE.release_unit_permit(gate, command)
    return _release_as(gate, command, execution_ref=None)


def _unproven_release_of(state: str) -> _Operation:
    def release(gate: MemoryEnvironmentGate, command: Any) -> Any:
        permit = gate.permit
        if command.proof is None and permit is not None and permit.start_state == state:
            return _release_as(gate, command, start_state="RESERVED")
        return _BASE.release_unit_permit(gate, command)

    return release


def _cancel_ignores_start(gate: MemoryEnvironmentGate, command: Any) -> Any:
    if command.resolution == "CANCEL_BEFORE_SEND":
        command = replace(command, resolution=None)
    return _BASE.release_unit_permit(gate, command)


def _release_ignores_generation(gate: MemoryEnvironmentGate, command: Any) -> Any:
    return _BASE.release_unit_permit(gate, replace(command, generation=None))


def _refund_forgets_token(gate: MemoryEnvironmentGate, command: Any) -> Any:
    released = _BASE.release_unit_permit(gate, command)
    gate.refunded.clear()
    return released


def _rewrite_fence(gate: MemoryEnvironmentGate, command: Any, state: FenceState) -> bool:
    fence = gate.fence
    version = fence.version + 1
    gate.fence = PromotionFence(
        fence.environment, state, command.promotion_id, version, command.now
    )
    return True


def _close_replay_rewrites(gate: MemoryEnvironmentGate, command: Any) -> Any:
    fence = gate.fence
    if fence.state is FenceState.CLOSED and fence.promotion_id == command.promotion_id:
        return _rewrite_fence(gate, command, FenceState.CLOSED)
    return _BASE.close_promotion_fence(gate, command)


def _close_takes_over_closed_fence(gate: MemoryEnvironmentGate, command: Any) -> Any:
    fence = gate.fence
    if fence.state is FenceState.CLOSED and fence.promotion_id != command.promotion_id:
        return _rewrite_fence(gate, command, FenceState.CLOSED)
    return _BASE.close_promotion_fence(gate, command)


def _late_close_recloses(gate: MemoryEnvironmentGate, command: Any) -> Any:
    fence = gate.fence
    if fence.state is FenceState.OPEN and fence.promotion_id == command.promotion_id:
        return _rewrite_fence(gate, command, FenceState.CLOSED)
    return _BASE.close_promotion_fence(gate, command)


def _close_refused_with_bound_permit(gate: MemoryEnvironmentGate, command: Any) -> Any:
    permit = gate.permit
    if permit is not None and permit.execution_ref is not None:
        return False
    return _BASE.close_promotion_fence(gate, command)


def _reopen_replay_rewrites(gate: MemoryEnvironmentGate, command: Any) -> Any:
    fence = gate.fence
    if fence.state is FenceState.OPEN and fence.promotion_id == command.promotion_id:
        return _rewrite_fence(gate, command, FenceState.OPEN)
    return _BASE.reopen_promotion_fence(gate, command)


def _reopen_accepts_fresh_fence(gate: MemoryEnvironmentGate, command: Any) -> Any:
    return gate.fence.promotion_id is None or _BASE.reopen_promotion_fence(gate, command)


MUTANTS: Final[dict[str, tuple[str, _Operation]]] = {
    "acquire_em_ambiente_vazio": ("acquire_unit_permit", _first_legacy_returns_stale_lease),
    "acquire_com_geracao_reserva_o_permit": ("acquire_unit_permit", _first_native_drops_request),
    "reentrada_precede_fence_fechado_e_permit_ocupado": (
        "acquire_unit_permit",
        _fence_closed_before_reentry,
    ),
    "lease_vencido_nao_permite_takeover": ("acquire_unit_permit", _expired_lease_is_taken_over),
    "fence_fechado_so_admite_o_canary_da_promocao": (
        "acquire_unit_permit",
        _legacy_permit_drops_canary,
    ),
    "token_e_monotonico_apos_release": ("bind_unit_permit", _bind_accepts_stale_token),
    "bind_e_idempotente_e_condicional_no_token": ("bind_unit_permit", _bind_overwrites_execution),
    "bind_do_permit_em_start_marca_started": ("bind_unit_permit", _bind_keeps_starting),
    "renew_e_condicional_no_token": ("renew_unit_permit", _renew_ignores_token),
    "reanchor_so_avanca_o_permit_sem_bind": ("reanchor_unit_permit", _reanchor_moves_back),
    "reanchor_recusa_permit_em_start": ("reanchor_unit_permit", _reanchor_ignores_start),
    "release_legado_sem_prova": ("release_unit_permit", _release_without_permit_succeeds),
    "release_por_ausencia_exige_anchor_e_permit_sem_bind": (
        "release_unit_permit",
        _anchored_release_ignores_bind,
    ),
    "release_sem_prova_exige_permit_reservado": (
        "release_unit_permit",
        _unproven_release_of("STARTED"),
    ),
    "release_sem_prova_recusa_permit_em_start": (
        "release_unit_permit",
        _unproven_release_of("STARTING"),
    ),
    "cancelamento_exige_permit_reservado_sem_bind": ("release_unit_permit", _cancel_ignores_start),
    "release_com_geracao_divergente_e_recusado": (
        "release_unit_permit",
        _release_ignores_generation,
    ),
    "recusa_devolve_a_tentativa_uma_vez": ("release_unit_permit", _refund_forgets_token),
    "close_fecha_e_o_replay_e_idempotente": ("close_promotion_fence", _close_replay_rewrites),
    "fence_fechado_recusa_outra_promocao": (
        "close_promotion_fence",
        _close_takes_over_closed_fence,
    ),
    "reopen_so_pela_promocao_que_fechou": ("reopen_promotion_fence", _reopen_replay_rewrites),
    "close_atrasado_apos_reopen_nao_refecha": ("close_promotion_fence", _late_close_recloses),
    "reopen_de_fence_nunca_fechado_e_recusado": (
        "reopen_promotion_fence",
        _reopen_accepts_fresh_fence,
    ),
    "close_preserva_o_permit_ocupado": ("close_promotion_fence", _close_refused_with_bound_permit),
    "acquire_nativo_do_canary_com_fence_fechado": (
        "acquire_unit_permit",
        _native_through_closed_fence_drops_canary,
    ),
    "acquire_nativo_do_canary_segue_o_fence": (
        "acquire_unit_permit",
        _native_canary_ignores_closed_fence,
    ),
}


def mutant_gate(environment: str, case_name: str) -> MemoryEnvironmentGate:
    """Gate em memória com o defeito do mutante do caso numa única operação da porta."""
    gate = MemoryEnvironmentGate(environment)
    operation, mutated = MUTANTS[case_name]
    setattr(gate, operation, lambda command: mutated(gate, command))
    return gate
