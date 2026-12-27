"""Envio recusado: só a marca no permit prova que nada foi iniciado."""

from __future__ import annotations

import json
from dataclasses import replace
from typing import TYPE_CHECKING, Any, cast

import pytest

from cnes_domain.control_plane.enums import DispatchOutcome, DispatchState
from cnes_domain.control_plane.errors import Conflict, ControlPlaneErrorCode
from cnes_domain.environment_gate.gate import REFUSED_START_STATE, AttemptRefund
from cnes_domain.environment_gate.ports import (
    ExecutionObservation,
    ExecutionPresence,
    UnitAdmission,
)
from cnes_domain.execution.ports import ExecutionStartRefused
from cnes_domain.orchestration.dispatch_compensation import record_refused_start
from cnes_domain.orchestration.dispatch_start import StartAdmission
from packages.cnes_domain.tests.orchestration.test_dispatch_admission import (
    ENV,
    GRACE,
    HOLDER,
    LEASE,
    NOW,
    OTHER,
    SECOND,
    _ref,
)
from packages.cnes_domain.tests.orchestration.test_dispatch_admission_claims import (
    _claim,
    _dispatch,
    native,
)

if TYPE_CHECKING:
    from cnes_domain.control_plane.commands import RefuseRunDispatchStart
    from cnes_domain.control_plane.entities import RunDispatch
    from cnes_domain.ports.control_plane import ControlPlanePort

__all__ = ["native"]
_ATTEMPT = StartAdmission(UnitAdmission(ENV, 1, 0, attempt_period="2026-10"), NOW, LEASE)


class _RefusalRecorder:
    def __init__(self) -> None:
        self.commands: list[RefuseRunDispatchStart] = []

    def refuse_run_dispatch_start(self, command: RefuseRunDispatchStart) -> bool:
        self.commands.append(command)
        return True


def _sent(**changes: object) -> RunDispatch:
    fields: dict[str, object] = {"state": DispatchState.STARTING, "start_claim": _claim()}
    return _dispatch().model_copy(update=fields | changes)


def _closed(outcome: DispatchOutcome) -> RunDispatch:
    return _sent(state=DispatchState.TERMINAL, terminal_outcome=outcome)


def _marked(native: Any, dispatch: RunDispatch | None, start_state: str) -> Any:
    gate, probe, control, service = native
    gate.permit = replace(gate.permit, start_state=start_state)
    control.dispatch = dispatch
    return gate, probe, control, service


def test_envio_recusado_fecha_o_dispatch_e_libera_o_permit_sem_carencia(native: Any) -> None:
    gate, _probe, control, service = _marked(native, _sent(), REFUSED_START_STATE)

    service.reconcile(NOW + SECOND)

    assert gate.permit is None
    (finish,) = control.writes
    assert (finish.dispatch_id, finish.outcome) == (HOLDER.dispatch_id, DispatchOutcome.FAILED)
    assert (finish.claim, finish.finished_at) == (_claim(), NOW + SECOND)
    (release,) = gate.releases
    assert (release.resolution, release.anchor) == ("START_REFUSED", NOW)
    assert json.loads(release.proof)["resolution"] == "START_REFUSED"
    assert release.refund is None


def test_recusa_provada_pede_a_devolucao_da_tentativa_contada(native: Any) -> None:
    gate, _probe, _control, service = _marked(native, _sent(), REFUSED_START_STATE)
    gate.permit = replace(gate.permit, attempt_period="2026-09")

    service.reconcile(NOW + SECOND)

    (release,) = gate.releases
    assert release.refund == AttemptRefund("2026-09", HOLDER.dispatch_id)


def test_execucao_terminada_nao_devolve_mesmo_com_a_marca(native: Any) -> None:
    gate, probe, _control, service = _marked(native, _sent(), REFUSED_START_STATE)
    gate.permit = replace(gate.permit, attempt_period="2026-09")
    ref = _ref(HOLDER.dispatch_id)
    probe.observation = ExecutionObservation(ExecutionPresence.TERMINAL, ref)

    service.reconcile(NOW + SECOND)

    (release,) = gate.releases
    assert (release.resolution, release.refund) == ("TERMINAL", None)


@pytest.mark.parametrize(
    "dispatch",
    [
        None,
        _sent(dispatch_id=OTHER.dispatch_id, generation=2),
        _closed(DispatchOutcome.FAILED),
        _closed(DispatchOutcome.CANCELED),
    ],
    ids=["dispatch_ausente", "geracao_seguinte", "ja_fechado", "revogado"],
)
def test_marca_do_permit_basta_quando_o_dispatch_ja_mudou(
    native: Any, dispatch: RunDispatch | None
) -> None:
    gate, _probe, control, service = _marked(native, dispatch, REFUSED_START_STATE)

    service.reconcile(NOW + SECOND)

    assert gate.permit is None
    assert control.writes == []


@pytest.mark.parametrize(
    "dispatch",
    [_sent(), _closed(DispatchOutcome.FAILED), _closed(DispatchOutcome.CANCELED)],
    ids=["enviado", "falhou", "revogado"],
)
def test_ausencia_sem_marca_no_permit_mantem_o_permit(native: Any, dispatch: RunDispatch) -> None:
    gate, _probe, control, service = _marked(native, dispatch, "STARTING")
    original = gate.permit

    service.reconcile(NOW + GRACE * 3)

    assert gate.permit == original
    assert gate.releases == control.writes == []


@pytest.mark.parametrize(
    "dispatch",
    [
        _sent(state=DispatchState.STARTED, execution_ref=_ref(HOLDER.dispatch_id)),
        _sent(start_claim=None),
        _sent(start_claim=_claim().model_copy(update={"permit_token": 2})),
    ],
    ids=["com_execucao", "sem_claim", "outro_token"],
)
def test_marca_contradita_pelo_dispatch_mantem_o_permit(native: Any, dispatch: RunDispatch) -> None:
    gate, _probe, control, service = _marked(native, dispatch, REFUSED_START_STATE)
    original = gate.permit

    service.reconcile(NOW + GRACE * 3)

    assert gate.permit == original
    assert gate.releases == control.writes == []


def test_permit_com_execucao_vinculada_nao_sai_por_recusa(native: Any) -> None:
    gate, _probe, control, service = _marked(native, _sent(), REFUSED_START_STATE)
    gate.permit = replace(gate.permit, execution_ref=_ref(HOLDER.dispatch_id))

    service.reconcile(NOW + GRACE * 3)

    assert gate.permit is not None
    assert gate.releases == control.writes == []


def test_fechamento_vencido_por_outra_escrita_libera_no_reconcile_seguinte(
    native: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    gate, _probe, control, service = _marked(native, _sent(), REFUSED_START_STATE)

    def _revoked_first(_command: object) -> None:
        control.dispatch = _closed(DispatchOutcome.CANCELED)
        raise Conflict(ControlPlaneErrorCode.DISPATCH_OUTCOME_CONFLICT)

    monkeypatch.setattr(control, "finish_run_dispatch", _revoked_first)
    service.settle(HOLDER, NOW)
    assert gate.permit is not None

    service.reconcile(NOW + SECOND)

    assert gate.permit is None


def test_recusa_grava_a_marca_com_o_claim_do_envio(caplog: pytest.LogCaptureFixture) -> None:
    control = _RefusalRecorder()
    command = _ATTEMPT.refuse(_dispatch(), _claim())

    record_refused_start(
        cast("ControlPlanePort", control), command, ExecutionStartRefused("AccessDeniedException")
    )

    (recorded,) = control.commands
    assert (recorded.claim, recorded.refused_at, recorded.environment) == (_claim(), NOW, ENV)
    assert recorded.attempt_period == "2026-10"
    assert caplog.messages == [
        f"dispatch_start_refused tenant_id={HOLDER.tenant_id} run_id={HOLDER.run_id} "
        f"dispatch_id={HOLDER.dispatch_id} error=AccessDeniedException recorded=True"
    ]


@pytest.mark.parametrize(
    ("claimed", "error"),
    [(True, TimeoutError("start")), (False, ExecutionStartRefused("AccessDeniedException"))],
    ids=["erro_ambiguo", "sem_semaforo"],
)
def test_erro_ambiguo_ou_inicio_sem_claim_nao_grava_recusa(claimed: bool, error: Exception) -> None:
    control = _RefusalRecorder()
    command = _ATTEMPT.refuse(_dispatch(), _claim() if claimed else None)

    record_refused_start(cast("ControlPlanePort", control), command, error)

    assert control.commands == []
