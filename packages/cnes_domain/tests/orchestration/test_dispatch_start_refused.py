"""Envio recusado: só a marca FAILED com o claim do permit prova que nada foi iniciado."""

from __future__ import annotations

import json
from dataclasses import replace
from typing import TYPE_CHECKING, Any, cast

import pytest

from cnes_domain.control_plane.enums import DispatchOutcome, DispatchState
from cnes_domain.environment_gate.ports import UnitAdmission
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
    _ControlBoundary,
    _dispatch,
    native,
)

if TYPE_CHECKING:
    from cnes_domain.control_plane.entities import RunDispatch
    from cnes_domain.ports.control_plane import ControlPlanePort

__all__ = ["native"]
_ATTEMPT = StartAdmission(UnitAdmission(ENV, 1, 0), NOW, LEASE)


def _refused(**changes: object) -> RunDispatch:
    fields: dict[str, object] = {
        "state": DispatchState.TERMINAL,
        "terminal_outcome": DispatchOutcome.FAILED,
        "start_claim": _claim(),
    }
    return _dispatch().model_copy(update=fields | changes)


def _starting(native: Any, dispatch: RunDispatch | None) -> Any:
    gate, probe, control, service = native
    gate.permit = replace(gate.permit, start_state="STARTING")
    control.dispatch = dispatch
    return gate, probe, control, service


def test_envio_recusado_libera_o_permit_sem_carencia(native: Any) -> None:
    gate, _probe, control, service = _starting(native, _refused())

    service.reconcile(NOW + SECOND)

    assert gate.permit is None
    assert control.writes == []
    (release,) = gate.releases
    assert (release.resolution, release.anchor) == ("START_REFUSED", NOW)
    assert json.loads(release.proof)["resolution"] == "START_REFUSED"


@pytest.mark.parametrize(
    "dispatch",
    [
        None,
        _refused(dispatch_id=OTHER.dispatch_id),
        _refused(terminal_outcome=DispatchOutcome.CANCELED),
        _refused(state=DispatchState.STARTING, terminal_outcome=None),
        _refused(execution_ref=_ref(HOLDER.dispatch_id)),
        _refused(start_claim=None),
        _refused(start_claim=_claim().model_copy(update={"permit_token": 2})),
        _refused(start_claim=_claim().model_copy(update={"generation": 2})),
        _refused(start_claim=_claim().model_copy(update={"request_sha256": "b" * 64})),
    ],
    ids=[
        "dispatch_ausente",
        "outro_dispatch",
        "revogado",
        "sem_marca",
        "com_execucao",
        "sem_claim",
        "outro_token",
        "outra_geracao",
        "outro_request",
    ],
)
def test_ausencia_sem_marca_de_recusa_do_mesmo_claim_mantem_o_permit(
    native: Any, dispatch: RunDispatch | None
) -> None:
    gate, _probe, control, service = _starting(native, dispatch)
    original = gate.permit

    service.reconcile(NOW + GRACE * 3)

    assert gate.permit == original
    assert gate.releases == control.writes == []


def test_permit_com_execucao_vinculada_nao_sai_por_recusa(native: Any) -> None:
    gate, _probe, _control, service = _starting(native, _refused())
    gate.permit = replace(gate.permit, execution_ref=_ref(HOLDER.dispatch_id))

    service.reconcile(NOW + GRACE * 3)

    assert gate.permit is not None
    assert gate.releases == []


def test_recusa_com_probe_falhando_libera_no_reconcile_seguinte(native: Any) -> None:
    gate, probe, _control, service = _starting(native, _refused())
    working = probe.probe

    def _down(dispatch_id: str) -> None:
        raise TimeoutError(dispatch_id)

    probe.probe = _down
    with pytest.raises(TimeoutError):
        service.settle(HOLDER, NOW)
    assert gate.permit is not None

    probe.probe = working
    service.reconcile(NOW + SECOND)

    assert gate.permit is None


def test_recusa_fecha_o_dispatch_como_failed_com_o_claim(caplog: pytest.LogCaptureFixture) -> None:
    control = _ControlBoundary()
    finish = _ATTEMPT.refuse(_dispatch(), _claim())

    record_refused_start(
        cast("ControlPlanePort", control), finish, ExecutionStartRefused("AccessDeniedException")
    )

    assert control.writes == [finish]
    assert (finish.outcome, finish.claim) == (DispatchOutcome.FAILED, _claim())
    assert caplog.messages == [
        f"dispatch_start_refused tenant_id={HOLDER.tenant_id} run_id={HOLDER.run_id} "
        f"dispatch_id={HOLDER.dispatch_id} error=AccessDeniedException"
    ]


@pytest.mark.parametrize(
    ("claimed", "error"),
    [(True, TimeoutError("start")), (False, ExecutionStartRefused("AccessDeniedException"))],
    ids=["erro_ambiguo", "sem_semaforo"],
)
def test_erro_ambiguo_ou_inicio_sem_claim_nao_grava_recusa(claimed: bool, error: Exception) -> None:
    control = _ControlBoundary()
    finish = _ATTEMPT.refuse(_dispatch(), _claim() if claimed else None)

    record_refused_start(cast("ControlPlanePort", control), finish, error)

    assert control.writes == []
