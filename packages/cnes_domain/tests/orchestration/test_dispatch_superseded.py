"""Permit de geração superada: a prova é da execução do dono, não do dispatch atual da run."""

from __future__ import annotations

import json
from dataclasses import replace
from typing import TYPE_CHECKING, Any

import pytest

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
    OTHER,
    SECOND,
    _ref,
)
from packages.cnes_domain.tests.orchestration.test_dispatch_admission_claims import (
    HASH,
    _dispatch,
    native,
)

if TYPE_CHECKING:
    from cnes_domain.control_plane.entities import RunDispatch

__all__ = ["native"]
_REF = _ref(HOLDER.dispatch_id)
_ENDED = ExecutionObservation(ExecutionPresence.TERMINAL, _REF, HASH, b'{"status":"ABORTED"}')


def _next_generation(**changes: object) -> RunDispatch:
    fields: dict[str, object] = {"dispatch_id": OTHER.dispatch_id, "generation": 2}
    return _dispatch().model_copy(update=fields | changes)


def _superseded(native: Any, start_state: str, **changes: object) -> Any:
    gate, probe, control, service = native
    gate.permit = replace(gate.permit, start_state=start_state)
    control.dispatch = _next_generation(**changes)
    return gate, probe, control, service


@pytest.mark.parametrize("start_state", ["RESERVED", "STARTING", "STARTED"])
@pytest.mark.parametrize("generation", [2, 5])
def test_execucao_encerrada_libera_sem_escrever_no_dispatch_atual(
    native: Any, start_state: str, generation: int
) -> None:
    gate, probe, control, service = _superseded(native, start_state, generation=generation)
    if start_state == "STARTED":
        gate.permit = replace(gate.permit, execution_ref=_REF)
    probe.observation = _ENDED

    service.reconcile(NOW + SECOND)

    assert gate.permit is None
    assert control.writes == []
    proof = json.loads(gate.releases[0].proof)
    assert (proof["resolution"], proof["generation"]) == ("TERMINAL", 1)
    assert proof["execution_ref"] == _REF


@pytest.mark.parametrize(
    "mismatch", ["execution", "digest", "same_generation", "older_generation", "legacy"]
)
def test_execucao_encerrada_sem_vinculo_com_o_permit_superado_retem(
    native: Any, mismatch: str
) -> None:
    gate, probe, control, service = _superseded(native, "STARTING")
    probe.observation = _ENDED
    if mismatch == "execution":
        gate.permit = replace(gate.permit, execution_ref=_ref(OTHER.dispatch_id))
    elif mismatch == "digest":
        probe.observation = replace(_ENDED, request_sha256="b" * 64)
    elif mismatch == "same_generation":
        control.dispatch = _next_generation(generation=1)
    elif mismatch == "older_generation":
        gate.permit = replace(gate.permit, generation=3)
    else:
        gate.permit = replace(gate.permit, generation=None)
    original = gate.permit

    service.reconcile(NOW + GRACE * 3)

    assert gate.permit == original
    assert gate.releases == control.writes == []


def test_execucao_viva_de_geracao_superada_retem_o_permit(native: Any) -> None:
    gate, probe, control, service = _superseded(native, "STARTING")
    probe.observation = ExecutionObservation(ExecutionPresence.RUNNING, _REF, HASH)
    original = gate.permit

    service.reconcile(NOW + GRACE * 3)

    assert gate.permit == original
    assert gate.releases == control.writes == []


def test_reserva_superada_nunca_enviada_libera_com_a_geracao_que_a_superou(native: Any) -> None:
    gate, _probe, control, service = _superseded(native, "RESERVED")

    service.reconcile(NOW + SECOND)

    assert gate.permit is None
    assert control.writes == []
    (release,) = gate.releases
    assert (release.resolution, release.anchor) == ("CANCEL_BEFORE_SEND", NOW)
    proof = json.loads(release.proof)
    assert proof["superseded_by"]["dispatch_id"] == OTHER.dispatch_id
    assert proof["superseded_by"]["generation"] == 2
    assert "cancellation" not in proof


def test_reserva_reivindicada_durante_o_probe_nao_e_liberada(native: Any) -> None:
    gate, probe, control, service = native
    working = probe.probe

    def _claimed_meanwhile(dispatch_id: str) -> ExecutionObservation:
        gate.permit = replace(gate.permit, start_state="STARTING")
        control.dispatch = _next_generation()
        return working(dispatch_id)

    probe.probe = _claimed_meanwhile

    service.reconcile(NOW + SECOND)

    assert gate.permit is not None
    assert gate.permit.start_state == "STARTING"
    assert len(gate.releases) == 1


def test_quota_esgotada_de_reserva_superada_devolve_o_permit(native: Any) -> None:
    gate, probe, control, service = native
    gate.permit = None
    gate.tokens = 0
    gate.counted[execution_period(NOW)] = {f"{index:016x}" for index in range(200)}
    control.dispatch = _next_generation()

    outcome = service.admit(HOLDER, NOW)

    assert outcome == DispatchDeferred(DeferralReason.MONTHLY_ATTEMPTS_EXHAUSTED)
    assert gate.permit is None
    assert probe.calls == control.writes == []


def test_recusa_de_geracao_superada_libera_o_permit(native: Any) -> None:
    gate, _probe, control, service = _superseded(native, "REFUSED", generation=4)

    service.reconcile(NOW + SECOND)

    assert gate.permit is None
    assert control.writes == []
    assert gate.releases[0].resolution == "START_REFUSED"


def test_envio_superado_sem_marca_de_recusa_retem_mesmo_ausente(native: Any) -> None:
    gate, _probe, control, service = _superseded(native, "STARTING")
    original = gate.permit

    service.reconcile(NOW + GRACE * 100)

    assert gate.permit == original
    assert gate.releases == control.writes == []


def test_execucao_vinculada_ausente_de_geracao_superada_retem(native: Any) -> None:
    gate, _probe, _control, service = _superseded(native, "STARTED")
    gate.permit = replace(gate.permit, execution_ref=_REF)

    service.reconcile(NOW + GRACE * 100)

    assert gate.permit is not None
    assert gate.releases == []
