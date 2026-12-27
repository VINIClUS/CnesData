"""Permit de geração superada: a prova é da execução do dono, não do dispatch atual da run."""

from __future__ import annotations

import json
from dataclasses import replace
from typing import TYPE_CHECKING, Any

import pytest

from cnes_domain.control_plane.entities import RunDispatch
from cnes_domain.control_plane.enums import DispatchOutcome, DispatchState
from cnes_domain.control_plane.transitions import refused_start_claim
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
    _claim,
    _dispatch,
    native,
)

if TYPE_CHECKING:
    from cnes_domain.control_plane.dispatch_start import DispatchStartClaim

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


@pytest.mark.parametrize("mismatch", ["execution", "digest", "same_generation", "legacy"])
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
    else:
        gate.permit = replace(gate.permit, generation=None)
    original = gate.permit

    service.reconcile(NOW + GRACE * 3)

    assert gate.permit == original
    assert gate.releases == control.writes == []


def test_execucao_viva_de_geracao_superada_retem_o_permit(native: Any) -> None:
    gate, probe, control, service = _superseded(native, "STARTING", refused_claim=_claim())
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
    gate, _probe, control, service = _superseded(
        native, "STARTING", generation=4, refused_claim=_claim()
    )

    service.reconcile(NOW + SECOND)

    assert gate.permit is None
    assert control.writes == []
    assert gate.releases[0].resolution == "START_REFUSED"


@pytest.mark.parametrize(
    "refused",
    [
        None,
        _claim().model_copy(update={"dispatch_id": OTHER.dispatch_id}),
        _claim().model_copy(update={"permit_token": 2}),
        _claim().model_copy(update={"generation": 2}),
        _claim().model_copy(update={"request_sha256": "b" * 64}),
    ],
    ids=["sem_recusa", "outro_dispatch", "outro_token", "outra_geracao", "outro_request"],
)
def test_envio_superado_sem_recusa_provada_retem_mesmo_ausente(
    native: Any, refused: DispatchStartClaim | None
) -> None:
    gate, _probe, control, service = _superseded(native, "STARTING", refused_claim=refused)
    original = gate.permit

    service.reconcile(NOW + GRACE * 100)

    assert gate.permit == original
    assert gate.releases == control.writes == []


def test_execucao_vinculada_ausente_de_geracao_superada_retem(native: Any) -> None:
    gate, _probe, _control, service = _superseded(native, "STARTED", refused_claim=_claim())
    gate.permit = replace(gate.permit, execution_ref=_REF)

    service.reconcile(NOW + GRACE * 100)

    assert gate.permit is not None
    assert gate.releases == []


def _closed(**changes: object) -> RunDispatch:
    fields: dict[str, object] = {
        "state": DispatchState.TERMINAL,
        "terminal_outcome": DispatchOutcome.FAILED,
        "start_claim": _claim(),
    }
    return _dispatch().model_copy(update=fields | changes)


@pytest.mark.parametrize(
    ("dispatch", "expected"),
    [
        (_closed(), _claim()),
        (_closed(terminal_outcome=DispatchOutcome.CANCELED), None),
        (_closed(execution_ref=_REF), None),
        (_closed(start_claim=None), None),
        (_next_generation(refused_claim=_claim()), _claim()),
        (_next_generation(), None),
    ],
    ids=["recusado", "compensado", "com_execucao", "sem_claim", "anterior", "nenhum"],
)
def test_so_a_recusa_do_envio_segue_para_a_geracao_seguinte(
    dispatch: RunDispatch, expected: DispatchStartClaim | None
) -> None:
    assert refused_start_claim(dispatch) == expected


def test_payload_omite_a_recusa_anterior_quando_nao_ha() -> None:
    refused = _next_generation(refused_claim=_claim())

    assert "refused_claim" not in json.loads(_dispatch().model_dump_json())
    assert RunDispatch.model_validate_json(refused.model_dump_json()) == refused
    assert refused.model_dump(mode="json")["refused_claim"]["dispatch_id"] == HOLDER.dispatch_id
