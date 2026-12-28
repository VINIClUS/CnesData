"""Dispatch fechado por revogação: o permit só sai quando nenhum envio foi reivindicado."""

from __future__ import annotations

import json
from dataclasses import replace
from typing import TYPE_CHECKING, Any

import pytest

from cnes_domain.control_plane.enums import DispatchOutcome, DispatchState
from cnes_domain.environment_gate.execution_quota import execution_period
from cnes_domain.environment_gate.ports import (
    DeferralReason,
    DispatchDeferred,
    ExecutionObservation,
    ExecutionPresence,
)
from packages.cnes_domain.tests.orchestration.test_dispatch_admission import (
    GRACE,
    HOLDER,
    NOW,
    SECOND,
    _ref,
)
from packages.cnes_domain.tests.orchestration.test_dispatch_admission_claims import (
    HASH,
    _claim,
    _dispatch,
    native,
)

if TYPE_CHECKING:
    from cnes_domain.control_plane.entities import RunDispatch

__all__ = ["native"]


def _revoked(**changes: object) -> RunDispatch:
    fields: dict[str, object] = {
        "state": DispatchState.TERMINAL,
        "terminal_outcome": DispatchOutcome.CANCELED,
    }
    return _dispatch().model_copy(update=fields | changes)


def test_dispatch_revogado_sem_claim_libera_a_reserva_com_a_prova(native: Any) -> None:
    gate, _probe, control, service = native
    control.dispatch = _revoked()

    service.reconcile(NOW + SECOND)

    assert gate.permit is None
    assert control.writes == []
    (release,) = gate.releases
    assert (release.resolution, release.anchor) == ("CANCEL_BEFORE_SEND", NOW)
    cancellation = json.loads(release.proof)["cancellation"]
    assert cancellation["dispatch_id"] == HOLDER.dispatch_id
    assert cancellation["start_claim"] is None
    assert cancellation["canceled_before_send"] is False


@pytest.mark.parametrize(
    "changes",
    [
        {"start_claim": _claim()},
        {"execution_ref": _ref(HOLDER.dispatch_id)},
        {"terminal_outcome": DispatchOutcome.FAILED},
        {"terminal_outcome": DispatchOutcome.SUCCEEDED},
        {"generation": 2},
    ],
    ids=["reivindicado", "vinculado", "falhou", "concluiu", "outra_geracao"],
)
def test_dispatch_encerrado_sem_prova_de_nao_envio_retem(
    native: Any, changes: dict[str, object]
) -> None:
    gate, _probe, control, service = native
    control.dispatch = _revoked(**changes)
    original = gate.permit

    service.reconcile(NOW + GRACE * 100)

    assert gate.permit == original
    assert gate.releases == control.writes == []


def test_cancelamento_antes_do_envio_vale_para_permit_readquirido(native: Any) -> None:
    gate, _probe, control, service = native
    gate.permit = replace(gate.permit, token=2)
    gate.tokens = 2
    control.dispatch = _revoked(start_claim=_claim(), canceled_before_send=True)

    service.reconcile(NOW + SECOND)

    assert gate.permit is None
    assert control.writes == []
    assert gate.releases[0].token == 2


def _reacquired(native: Any, token: int = 2, **changes: object) -> Any:
    gate, probe, control, service = native
    gate.permit = replace(gate.permit, token=token)
    gate.tokens = token
    control.dispatch = _revoked(start_claim=_claim(), **changes)
    return gate, probe, control, service


@pytest.mark.parametrize("outcome", list(DispatchOutcome))
@pytest.mark.parametrize("presence", [ExecutionPresence.ABSENT, ExecutionPresence.TERMINAL])
def test_claim_de_permit_anterior_libera_o_permit_readquirido(
    native: Any, outcome: DispatchOutcome, presence: ExecutionPresence
) -> None:
    gate, probe, control, service = _reacquired(native, terminal_outcome=outcome)
    if presence is ExecutionPresence.TERMINAL:
        probe.observation = ExecutionObservation(presence, _ref(HOLDER.dispatch_id), HASH)

    service.reconcile(NOW + SECOND)

    assert gate.permit is None
    assert control.writes == []


@pytest.mark.parametrize("presence", list(ExecutionPresence))
@pytest.mark.parametrize("retained", ["starting", "vinculado", "aberto", "claim_posterior"])
def test_permit_readquirido_sem_prova_fica_retido(
    native: Any, presence: ExecutionPresence, retained: str
) -> None:
    gate, probe, control, service = _reacquired(native)
    claim = _claim()
    if retained == "starting":
        gate.permit = replace(gate.permit, start_state="STARTING")
    elif retained == "vinculado":
        gate.permit = replace(gate.permit, execution_ref=_ref("00000000000000ff"))
    elif retained == "aberto":
        control.dispatch = _dispatch().model_copy(
            update={"state": DispatchState.STARTING, "start_claim": claim}
        )
        control.cancel_allowed = False
    else:
        later = claim.model_copy(update={"permit_token": 3})
        control.dispatch = _revoked(start_claim=later)
    ref = None if presence is ExecutionPresence.ABSENT else _ref(HOLDER.dispatch_id)
    probe.observation = ExecutionObservation(presence, ref, HASH if ref else None)

    service.reconcile(NOW + GRACE * 100)

    assert gate.permit is not None
    assert gate.permit.token == 2
    assert gate.releases == []


def test_execucao_viva_retem_o_permit_readquirido(native: Any) -> None:
    gate, probe, _control, service = _reacquired(native)
    probe.observation = ExecutionObservation(
        ExecutionPresence.RUNNING, _ref(HOLDER.dispatch_id), HASH
    )
    original = gate.permit

    service.reconcile(NOW + GRACE * 100)

    assert gate.permit == original
    assert gate.releases == []


@pytest.mark.parametrize("start_state", ["STARTING", "STARTED", None])
def test_dispatch_revogado_sem_claim_retem_permit_fora_de_reserved(
    native: Any, start_state: str | None
) -> None:
    gate, _probe, control, service = native
    gate.permit = replace(gate.permit, start_state=start_state)
    control.dispatch = _revoked()
    original = gate.permit

    service.reconcile(NOW + GRACE * 100)

    assert gate.permit == original
    assert gate.releases == control.writes == []


@pytest.mark.parametrize("presence", [ExecutionPresence.RUNNING, ExecutionPresence.TERMINAL])
def test_execucao_observada_prevalece_sobre_o_dispatch_revogado_sem_claim(
    native: Any, presence: ExecutionPresence
) -> None:
    gate, probe, control, service = native
    control.dispatch = _revoked()
    probe.observation = ExecutionObservation(presence, _ref(HOLDER.dispatch_id), HASH)

    service.reconcile(NOW + SECOND)

    assert gate.permit is not None
    assert gate.releases == control.writes == []


def test_quota_esgotada_de_dispatch_revogado_devolve_o_permit(native: Any) -> None:
    gate, probe, control, service = native
    gate.permit = None
    gate.tokens = 0
    gate.counted[execution_period(NOW)] = {f"{index:016x}" for index in range(200)}
    control.dispatch = _revoked()

    outcome = service.admit(HOLDER, NOW)

    assert outcome == DispatchDeferred(DeferralReason.MONTHLY_ATTEMPTS_EXHAUSTED)
    assert gate.permit is None
    assert probe.calls == control.writes == []
