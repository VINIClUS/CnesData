"""Casos de conformidade do gate de ambiente: as regras do permit e do fence numa só tabela."""

from __future__ import annotations

from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any, Final

from cnes_domain.environment_gate.execution_quota import (
    AttemptOutcome,
    AttemptStatus,
    ConsumeExecutionAttempt,
    execution_period,
)
from cnes_domain.environment_gate.gate import (
    AcquireUnitPermit,
    AcquisitionStatus,
    AttemptRefund,
    BindUnitPermit,
    ClosePromotionFence,
    FenceState,
    PermitAcquisition,
    PermitHolder,
    ReanchorUnitPermit,
    ReleaseUnitPermit,
    RenewUnitPermit,
    ReopenPromotionFence,
    UnitPermit,
)
from cnes_domain.environment_gate.ports import EnvironmentGatePort
from cnes_domain.kernel.types import TenantId

if TYPE_CHECKING:
    from collections.abc import Callable

    type Seed = Callable[[UnitPermit], None]
    type _Runner = Callable[[Any, Seed], None]

ENV: Final = "prod"
NOW: Final = datetime(2026, 10, 11, 12, tzinfo=UTC)
LATER: Final = NOW + timedelta(minutes=30)
LEASE: Final = 300
PROMOTION: Final = "release-2026-10-11"
OTHER_PROMOTION: Final = "release-2026-10-12"
REQUEST: Final = "a" * 64
PROOF: Final = b'{"resolution":"TERMINAL"}\n'
HOLDER: Final = PermitHolder(TenantId("354130"), "run-01", "0123456789abcdef")
OTHER: Final = PermitHolder(TenantId("354130"), "run-02", "fedcba9876543210")
NATIVE: Final = PermitHolder(TenantId("354130"), "run-03", "00000000000000ff", 1, REQUEST)
# The request_sha256 the product frame derives for this holder's dispatch: its acquire goes
# through aws/mode_canary_dispatch.py in the frame adapter (environment_gate_moto.py).
CANARY_REQUEST: Final = "be2894f7e88b9cee216702d61bce04923ab65ffd6326220e14a6b1b320a98642"
CANARY: Final = PermitHolder(TenantId("354130"), "run-04", "00000000000000aa", 1, CANARY_REQUEST)
# Audit evidence the adapter writes beside the rules; no rule reads it back (see the PR).
EVIDENCE_FIELDS: Final = frozenset(
    {"closed_membership", "closed_membership_sha256", "close_receipt", "confirmed_at", "settlement"}
)
PROJECTED_FIELDS: Final = frozenset(
    {"environment", "permit", "state", "promotion_id", "version", "changed_at"}
)
_OPEN: Final = (FenceState.OPEN, None, 0, None)


@dataclass(frozen=True, slots=True)
class EnvironmentGateCase:
    """Executa um cenário do permit ou do fence contra um adapter do gate."""

    name: str
    _runner: _Runner = field(repr=False, compare=False)

    def run(self, gate: Any, seed: Seed) -> None:
        """Executa o caso e identifica qualquer falha pelo nome."""
        assert isinstance(gate, EnvironmentGatePort), f"case={self.name}"
        try:
            self._runner(gate, seed)
        except Exception as error:
            raise AssertionError(f"case={self.name}") from error


def _acquire(
    holder: PermitHolder = HOLDER, *, canary: str | None = None, now: datetime = NOW
) -> AcquireUnitPermit:
    return AcquireUnitPermit(ENV, holder, now, LEASE, canary)


def _identity(holder: PermitHolder) -> PermitHolder:
    return PermitHolder(holder.tenant_id, holder.run_id, holder.dispatch_id)


def _issued(token: int, holder: PermitHolder = HOLDER, canary: str | None = None) -> UnitPermit:
    lease_until = NOW + timedelta(seconds=LEASE)
    return UnitPermit(ENV, token, _identity(holder), None, NOW, lease_until, canary)


def _reserved(token: int, holder: PermitHolder = NATIVE) -> UnitPermit:
    issued = _issued(token, holder)
    return replace(issued, generation=1, request_sha256=REQUEST, start_state="RESERVED")


def _starting(token: int) -> UnitPermit:
    return replace(_reserved(token), start_state="STARTING", fence_version=1)


def _canary_reserved(token: int, canary: str) -> UnitPermit:
    issued = _issued(token, CANARY, canary)
    return replace(issued, generation=1, request_sha256=CANARY_REQUEST, start_state="RESERVED")


def _holder_view(holder: PermitHolder) -> tuple[object, ...]:
    return (
        holder.tenant_id,
        holder.run_id,
        holder.dispatch_id,
        holder.generation,
        holder.request_sha256,
    )


def _expect(gate: Any, permit: UnitPermit | None, fence: tuple[object, ...] = _OPEN) -> None:
    state = gate.observe_environment_gate(ENV)
    assert state.permit == permit, state.permit
    if permit is not None and state.permit is not None:
        assert _holder_view(state.permit.holder) == _holder_view(permit.holder)
    observed = state.fence
    assert (observed.state, observed.promotion_id, observed.version, observed.changed_at) == fence


def _bind(token: int, execution_ref: str = "exec-1", now: datetime = NOW) -> BindUnitPermit:
    return BindUnitPermit(ENV, token, execution_ref, now)


def _close(promotion: str = PROMOTION, now: datetime = NOW) -> ClosePromotionFence:
    return ClosePromotionFence(ENV, promotion, now)


def _reopen(promotion: str = PROMOTION, now: datetime = LATER) -> ReopenPromotionFence:
    return ReopenPromotionFence(ENV, promotion, now)


def _case_acquire_em_ambiente_vazio(gate: Any, seed: Seed) -> None:
    acquisition = gate.acquire_unit_permit(_acquire())

    assert acquisition == PermitAcquisition(AcquisitionStatus.ACQUIRED, _issued(1))
    _expect(gate, _issued(1))


def _case_acquire_com_geracao_reserva_o_permit(gate: Any, seed: Seed) -> None:
    acquisition = gate.acquire_unit_permit(_acquire(NATIVE))

    assert acquisition == PermitAcquisition(AcquisitionStatus.ACQUIRED, _reserved(1))
    _expect(gate, _reserved(1))


def _case_reentrada_precede_fence_fechado_e_permit_ocupado(gate: Any, seed: Seed) -> None:
    first = _issued(1)
    gate.acquire_unit_permit(_acquire())

    assert gate.close_promotion_fence(_close()) is True
    again = gate.acquire_unit_permit(_acquire(now=LATER))
    blocked = gate.acquire_unit_permit(_acquire(OTHER))
    canary = gate.acquire_unit_permit(_acquire(OTHER, canary=PROMOTION))

    assert again == PermitAcquisition(AcquisitionStatus.REENTERED, first)
    assert blocked == PermitAcquisition(AcquisitionStatus.FENCE_CLOSED, first)
    assert canary == PermitAcquisition(AcquisitionStatus.HELD, first)
    _expect(gate, first, (FenceState.CLOSED, PROMOTION, 1, NOW))


def _case_lease_vencido_nao_permite_takeover(gate: Any, seed: Seed) -> None:
    gate.acquire_unit_permit(_acquire())

    late = gate.acquire_unit_permit(_acquire(OTHER, now=NOW + timedelta(days=3)))

    assert late == PermitAcquisition(AcquisitionStatus.HELD, _issued(1))
    _expect(gate, _issued(1))


def _case_fence_fechado_so_admite_o_canary_da_promocao(gate: Any, seed: Seed) -> None:
    gate.close_promotion_fence(_close())

    blocked = gate.acquire_unit_permit(_acquire())
    foreign = gate.acquire_unit_permit(_acquire(canary=OTHER_PROMOTION))
    canary = gate.acquire_unit_permit(_acquire(OTHER, canary=PROMOTION))

    assert blocked == PermitAcquisition(AcquisitionStatus.FENCE_CLOSED, None)
    assert foreign == PermitAcquisition(AcquisitionStatus.FENCE_CLOSED, None)
    expected = _issued(1, OTHER, PROMOTION)
    assert canary == PermitAcquisition(AcquisitionStatus.ACQUIRED, expected)
    _expect(gate, expected, (FenceState.CLOSED, PROMOTION, 1, NOW))


def _case_token_e_monotonico_apos_release(gate: Any, seed: Seed) -> None:
    gate.acquire_unit_permit(_acquire(canary=PROMOTION))
    assert gate.bind_unit_permit(_bind(1)) is True

    assert gate.release_unit_permit(ReleaseUnitPermit(ENV, 1, LATER)) is True
    successor = gate.acquire_unit_permit(_acquire(OTHER))

    assert successor == PermitAcquisition(AcquisitionStatus.ACQUIRED, _issued(2, OTHER))
    assert gate.bind_unit_permit(_bind(1, now=LATER)) is False
    assert gate.release_unit_permit(ReleaseUnitPermit(ENV, 1, LATER)) is False
    _expect(gate, _issued(2, OTHER))


def _case_bind_e_idempotente_e_condicional_no_token(gate: Any, seed: Seed) -> None:
    gate.acquire_unit_permit(_acquire())

    assert gate.bind_unit_permit(_bind(1)) is True
    assert gate.bind_unit_permit(_bind(1, now=LATER)) is True
    assert gate.bind_unit_permit(_bind(1, "exec-2", LATER)) is False
    assert gate.bind_unit_permit(_bind(2, now=LATER)) is False
    _expect(gate, replace(_issued(1), execution_ref="exec-1", start_state="STARTED"))


def _case_bind_do_permit_em_start_marca_started(gate: Any, seed: Seed) -> None:
    seed(_starting(1))

    assert gate.bind_unit_permit(_bind(1)) is True
    _expect(gate, replace(_starting(1), execution_ref="exec-1", start_state="STARTED"))


def _case_renew_e_condicional_no_token(gate: Any, seed: Seed) -> None:
    gate.acquire_unit_permit(_acquire())

    assert gate.renew_unit_permit(RenewUnitPermit(ENV, 2, LATER, 600)) is False
    assert gate.renew_unit_permit(RenewUnitPermit(ENV, 1, LATER, 600)) is True
    _expect(gate, replace(_issued(1), lease_until=LATER + timedelta(seconds=600)))
    assert gate.release_unit_permit(ReleaseUnitPermit(ENV, 1, LATER)) is True
    assert gate.renew_unit_permit(RenewUnitPermit(ENV, 1, LATER, 600)) is False
    _expect(gate, None)


def _case_reanchor_so_avanca_o_permit_sem_bind(gate: Any, seed: Seed) -> None:
    gate.acquire_unit_permit(_acquire())
    later = LATER + timedelta(minutes=5)

    assert gate.reanchor_unit_permit(ReanchorUnitPermit(ENV, 2, LATER)) is False
    assert (
        gate.reanchor_unit_permit(ReanchorUnitPermit(ENV, 1, NOW - timedelta(seconds=1))) is False
    )
    assert gate.reanchor_unit_permit(ReanchorUnitPermit(ENV, 1, NOW)) is True
    assert gate.reanchor_unit_permit(ReanchorUnitPermit(ENV, 1, later)) is True
    _expect(gate, replace(_issued(1), acquired_at=later))
    assert gate.bind_unit_permit(_bind(1, now=later)) is True
    assert gate.reanchor_unit_permit(ReanchorUnitPermit(ENV, 1, later)) is False
    legacy_bound = replace(_issued(1), execution_ref="exec-1")
    seed(legacy_bound)
    assert gate.reanchor_unit_permit(ReanchorUnitPermit(ENV, 1, later)) is False
    _expect(gate, legacy_bound)


def _case_reanchor_recusa_permit_em_start(gate: Any, seed: Seed) -> None:
    seed(_starting(1))

    assert gate.reanchor_unit_permit(ReanchorUnitPermit(ENV, 1, LATER)) is False
    _expect(gate, _starting(1))


def _case_release_legado_sem_prova(gate: Any, seed: Seed) -> None:
    gate.acquire_unit_permit(_acquire())
    gate.bind_unit_permit(_bind(1))

    assert gate.release_unit_permit(ReleaseUnitPermit(ENV, 2, LATER)) is False
    assert gate.release_unit_permit(ReleaseUnitPermit(ENV, 1, LATER)) is True
    assert gate.release_unit_permit(ReleaseUnitPermit(ENV, 1, LATER)) is False
    _expect(gate, None)


def _case_release_por_ausencia_exige_anchor_e_permit_sem_bind(gate: Any, seed: Seed) -> None:
    gate.acquire_unit_permit(_acquire())
    gate.reanchor_unit_permit(ReanchorUnitPermit(ENV, 1, LATER))

    assert gate.release_unit_permit(ReleaseUnitPermit(ENV, 1, LATER, NOW)) is False
    assert gate.release_unit_permit(ReleaseUnitPermit(ENV, 1, LATER, LATER)) is True
    gate.acquire_unit_permit(_acquire(OTHER))
    gate.bind_unit_permit(_bind(2, "exec-2"))
    assert gate.release_unit_permit(ReleaseUnitPermit(ENV, 2, LATER, NOW)) is False
    _expect(gate, replace(_issued(2, OTHER), execution_ref="exec-2", start_state="STARTED"))


def _case_release_sem_prova_exige_permit_reservado(gate: Any, seed: Seed) -> None:
    gate.acquire_unit_permit(_acquire(NATIVE))
    assert gate.release_unit_permit(ReleaseUnitPermit(ENV, 1, NOW)) is True
    gate.acquire_unit_permit(_acquire(NATIVE))
    gate.bind_unit_permit(_bind(2))
    started = replace(_reserved(2), execution_ref="exec-1", start_state="STARTED")

    assert gate.release_unit_permit(ReleaseUnitPermit(ENV, 2, LATER)) is False
    _expect(gate, started)
    terminal = ReleaseUnitPermit(ENV, 2, LATER, None, 1, "TERMINAL", PROOF)
    assert gate.release_unit_permit(terminal) is True
    _expect(gate, None)


def _case_release_sem_prova_recusa_permit_em_start(gate: Any, seed: Seed) -> None:
    seed(_starting(1))

    assert gate.release_unit_permit(ReleaseUnitPermit(ENV, 1, LATER)) is False
    _expect(gate, _starting(1))
    assert gate.release_unit_permit(ReleaseUnitPermit(ENV, 1, LATER, proof=PROOF)) is True
    gate.acquire_unit_permit(_acquire(NATIVE))
    _expect(gate, _reserved(2))


def _cancel(
    token: int, anchor: datetime | None = NOW, generation: int | None = 1
) -> ReleaseUnitPermit:
    return ReleaseUnitPermit(ENV, token, LATER, anchor, generation, "CANCEL_BEFORE_SEND", PROOF)


def _case_cancelamento_exige_permit_reservado_sem_bind(gate: Any, seed: Seed) -> None:
    seed(_starting(1))
    assert gate.release_unit_permit(_cancel(1)) is False
    seed(replace(_starting(1), execution_ref="exec-1", start_state="STARTED"))
    assert gate.release_unit_permit(_cancel(1, None)) is False
    seed(replace(_reserved(1), execution_ref="exec-1"))
    assert gate.release_unit_permit(_cancel(1, None)) is False
    seed(_issued(1))
    assert gate.release_unit_permit(_cancel(1, NOW, None)) is False
    seed(_reserved(2))

    assert gate.release_unit_permit(_cancel(2)) is True
    _expect(gate, None)


def _case_release_com_geracao_divergente_e_recusado(gate: Any, seed: Seed) -> None:
    gate.acquire_unit_permit(_acquire(NATIVE))
    divergent = ReleaseUnitPermit(ENV, 1, NOW, generation=2)

    assert gate.release_unit_permit(divergent) is False
    assert gate.release_unit_permit(ReleaseUnitPermit(ENV, 1, NOW, generation=1)) is True
    gate.acquire_unit_permit(_acquire())
    assert gate.release_unit_permit(ReleaseUnitPermit(ENV, 2, NOW, generation=1)) is False
    _expect(gate, _issued(2))


def _consume(token: int, holder: PermitHolder = NATIVE) -> ConsumeExecutionAttempt:
    return ConsumeExecutionAttempt(ENV, execution_period(NOW), holder.dispatch_id, NOW, token=token)


def _refusal(refund: AttemptRefund) -> ReleaseUnitPermit:
    return ReleaseUnitPermit(ENV, 1, LATER, NOW, 1, "START_REFUSED", PROOF, refund)


def _case_recusa_devolve_a_tentativa_uma_vez(gate: Any, seed: Seed) -> None:
    month = execution_period(NOW)
    refund = AttemptRefund(month, NATIVE.dispatch_id)
    seed(_starting(1))
    assert gate.consume_execution_attempt(_consume(1)).status is AttemptStatus.COUNTED
    assert gate.release_unit_permit(_refusal(refund)) is False
    refused = replace(_starting(1), start_state="REFUSED", attempt_period=month)
    seed(refused)
    assert gate.release_unit_permit(_refusal(replace(refund, period="2026-11"))) is False
    assert gate.release_unit_permit(_refusal(replace(refund, dispatch_id="a" * 16))) is False
    _expect(gate, refused)

    assert gate.release_unit_permit(_refusal(refund)) is True
    _expect(gate, None)
    late = gate.consume_execution_attempt(_consume(1))
    assert late == AttemptOutcome(AttemptStatus.REFUNDED, 0, 200)
    following = gate.consume_execution_attempt(_consume(2, OTHER))
    assert following == AttemptOutcome(AttemptStatus.COUNTED, 1, 200)


# Not covered, accepted as unreachable: replaying a close on a CLOSED fence without
# closed_membership_sha256 is False in the adapter and True in close_fence. Only a legacy fence
# item written before the membership snapshot (#497) has that shape; no port operation makes one.
def _case_close_fecha_e_o_replay_e_idempotente(gate: Any, seed: Seed) -> None:
    assert gate.close_promotion_fence(_close()) is True
    assert gate.close_promotion_fence(_close(now=LATER)) is True
    _expect(gate, None, (FenceState.CLOSED, PROMOTION, 1, NOW))


def _case_fence_fechado_recusa_outra_promocao(gate: Any, seed: Seed) -> None:
    gate.close_promotion_fence(_close())

    assert gate.close_promotion_fence(_close(OTHER_PROMOTION, LATER)) is False
    assert gate.reopen_promotion_fence(_reopen(OTHER_PROMOTION)) is False
    _expect(gate, None, (FenceState.CLOSED, PROMOTION, 1, NOW))


def _case_reopen_so_pela_promocao_que_fechou(gate: Any, seed: Seed) -> None:
    gate.close_promotion_fence(_close())

    assert gate.reopen_promotion_fence(_reopen()) is True
    assert gate.reopen_promotion_fence(_reopen(now=LATER + timedelta(minutes=1))) is True
    _expect(gate, None, (FenceState.OPEN, PROMOTION, 2, LATER))


def _case_close_atrasado_apos_reopen_nao_refecha(gate: Any, seed: Seed) -> None:
    gate.close_promotion_fence(_close())
    gate.reopen_promotion_fence(_reopen())
    later = LATER + timedelta(minutes=1)

    assert gate.close_promotion_fence(_close()) is False
    assert gate.close_promotion_fence(_close(OTHER_PROMOTION, later)) is True
    _expect(gate, None, (FenceState.CLOSED, OTHER_PROMOTION, 3, later))


def _case_reopen_de_fence_nunca_fechado_e_recusado(gate: Any, seed: Seed) -> None:
    assert gate.reopen_promotion_fence(_reopen()) is False
    _expect(gate, None)


def _case_close_preserva_o_permit_ocupado(gate: Any, seed: Seed) -> None:
    gate.acquire_unit_permit(_acquire())
    gate.bind_unit_permit(_bind(1))
    bound = replace(_issued(1), execution_ref="exec-1", start_state="STARTED")

    assert gate.close_promotion_fence(_close()) is True
    blocked = gate.acquire_unit_permit(_acquire(OTHER, canary=OTHER_PROMOTION))

    assert blocked == PermitAcquisition(AcquisitionStatus.FENCE_CLOSED, bound)
    _expect(gate, bound, (FenceState.CLOSED, PROMOTION, 1, NOW))


def _case_acquire_nativo_do_canary_com_fence_fechado(gate: Any, seed: Seed) -> None:
    gate.close_promotion_fence(_close())
    reserved = _canary_reserved(1, PROMOTION)

    acquisition = gate.acquire_unit_permit(_acquire(CANARY, canary=PROMOTION))
    again = gate.acquire_unit_permit(_acquire(CANARY, canary=PROMOTION, now=LATER))

    assert acquisition == PermitAcquisition(AcquisitionStatus.ACQUIRED, reserved)
    assert again == PermitAcquisition(AcquisitionStatus.REENTERED, reserved)
    assert gate.bind_unit_permit(_bind(1)) is True
    assert gate.renew_unit_permit(RenewUnitPermit(ENV, 1, LATER, 600)) is True
    lease_until = LATER + timedelta(seconds=600)
    started = replace(reserved, execution_ref="exec-1", start_state="STARTED")
    _expect(gate, replace(started, lease_until=lease_until), (FenceState.CLOSED, PROMOTION, 1, NOW))


def _case_acquire_nativo_do_canary_segue_o_fence(gate: Any, seed: Seed) -> None:
    gate.close_promotion_fence(_close())

    blocked = gate.acquire_unit_permit(_acquire(CANARY, canary=OTHER_PROMOTION))
    assert gate.reopen_promotion_fence(_reopen()) is True
    admitted = gate.acquire_unit_permit(_acquire(CANARY, canary=OTHER_PROMOTION))

    assert blocked == PermitAcquisition(AcquisitionStatus.FENCE_CLOSED, None)
    reserved = _canary_reserved(1, OTHER_PROMOTION)
    assert admitted == PermitAcquisition(AcquisitionStatus.ACQUIRED, reserved)
    _expect(gate, reserved, (FenceState.OPEN, PROMOTION, 2, LATER))


def environment_gate_cases() -> tuple[EnvironmentGateCase, ...]:
    """Retorna o catálogo estável de cenários do permit e do fence."""
    runners = (
        _case_acquire_em_ambiente_vazio,
        _case_acquire_com_geracao_reserva_o_permit,
        _case_reentrada_precede_fence_fechado_e_permit_ocupado,
        _case_lease_vencido_nao_permite_takeover,
        _case_fence_fechado_so_admite_o_canary_da_promocao,
        _case_token_e_monotonico_apos_release,
        _case_bind_e_idempotente_e_condicional_no_token,
        _case_bind_do_permit_em_start_marca_started,
        _case_renew_e_condicional_no_token,
        _case_reanchor_so_avanca_o_permit_sem_bind,
        _case_reanchor_recusa_permit_em_start,
        _case_release_legado_sem_prova,
        _case_release_por_ausencia_exige_anchor_e_permit_sem_bind,
        _case_release_sem_prova_exige_permit_reservado,
        _case_release_sem_prova_recusa_permit_em_start,
        _case_cancelamento_exige_permit_reservado_sem_bind,
        _case_release_com_geracao_divergente_e_recusado,
        _case_recusa_devolve_a_tentativa_uma_vez,
        _case_close_fecha_e_o_replay_e_idempotente,
        _case_fence_fechado_recusa_outra_promocao,
        _case_reopen_so_pela_promocao_que_fechou,
        _case_close_atrasado_apos_reopen_nao_refecha,
        _case_reopen_de_fence_nunca_fechado_e_recusado,
        _case_close_preserva_o_permit_ocupado,
        _case_acquire_nativo_do_canary_com_fence_fechado,
        _case_acquire_nativo_do_canary_segue_o_fence,
    )
    return tuple(
        EnvironmentGateCase(runner.__name__.removeprefix("_case_"), runner) for runner in runners
    )


__all__ = [
    "CANARY",
    "ENV",
    "EVIDENCE_FIELDS",
    "NOW",
    "PROJECTED_FIELDS",
    "EnvironmentGateCase",
    "environment_gate_cases",
]
