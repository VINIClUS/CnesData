"""Revogação real antes, durante e depois do claim_start: o que solta e o que retém o permit."""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import timedelta
from typing import TYPE_CHECKING, Any

import pytest

from cnes_domain.billing.core.errors import RetryableBillingError
from cnes_domain.control_plane.commands import ClaimRunDispatchStart, RefuseRunDispatchStart
from cnes_domain.control_plane.dispatch_start import DispatchStartClaim
from cnes_domain.control_plane.enums import DispatchOutcome, DispatchState
from cnes_domain.environment_gate.gate import PermitHolder
from cnes_domain.environment_gate.ports import (
    DeferralReason,
    DispatchDeferred,
    ExecutionObservation,
    ExecutionPresence,
    UnitAdmission,
)
from cnes_domain.kernel.types import TenantId
from cnes_domain.orchestration.dispatch_admission import (
    AdmissionDependencies,
    EnvironmentAdmission,
)
from packages.cnes_infra.tests.billing.quota_support import TENANT
from packages.cnes_infra.tests.billing.revocation_support import (
    LEASE_SECONDS,
    RUN_ID,
    RevEnv,
    before_transaction,
    create_run,
    make_unit,
    open_env,
    put_units,
    reserve_wave,
    stored_dispatch,
)
from packages.cnes_infra.tests.billing.test_dynamodb_revocation_service import (
    COMMAND,
    RecordingExecutor,
    build_service,
)

if TYPE_CHECKING:
    from collections.abc import Iterator

    from cnes_domain.control_plane.entities import RunDispatch
    from cnes_domain.environment_gate.gate import UnitPermit

_HASH = "a" * 64
_RIVAL = PermitHolder(TenantId("999999"), "other-run", "00000000000000ff", 1, "b" * 64)
_HELD = DispatchDeferred(DeferralReason.PERMIT_HELD)


class _Probe:
    def __init__(self) -> None:
        self.observation = ExecutionObservation(ExecutionPresence.ABSENT, None)

    def probe(self, dispatch_id: str) -> ExecutionObservation:
        assert dispatch_id
        return self.observation


@dataclass(frozen=True, slots=True)
class _Scenario:
    env: RevEnv
    dispatch: RunDispatch
    admission: EnvironmentAdmission
    probe: _Probe

    @property
    def holder(self) -> PermitHolder:
        dispatch = self.dispatch
        return PermitHolder(TENANT, RUN_ID, dispatch.dispatch_id, dispatch.generation, _HASH)

    def permit(self) -> UnitPermit | None:
        return self.env.plane.observe_environment_gate("prod").permit

    def settlement(self) -> dict[str, Any]:
        settlement = self.env.plane.observe_environment_gate("prod").settlement
        assert settlement is not None
        return json.loads(settlement)

    def admit(self) -> UnitAdmission:
        admitted = self.admission.admit(self.holder, self.env.clock.now())
        assert isinstance(admitted, UnitAdmission)
        return admitted

    def start_claim(self) -> DispatchStartClaim:
        permit = self.permit()
        assert permit is not None
        return DispatchStartClaim(
            dispatch_id=self.dispatch.dispatch_id,
            generation=self.dispatch.generation,
            permit_token=permit.token,
            fence_version=0,
            request_sha256=_HASH,
        )

    def claim_start(self) -> RunDispatch | None:
        return self.env.plane.claim_run_dispatch_start(
            ClaimRunDispatchStart(
                tenant_id=TENANT,
                run_id=RUN_ID,
                dispatch_id=self.dispatch.dispatch_id,
                claim=self.start_claim(),
                now=self.env.clock.now(),
                lease_seconds=LEASE_SECONDS,
            )
        )

    def refuse_start(self) -> None:
        claimed = self.claim_start()
        assert claimed is not None
        assert claimed.start_claim is not None
        refusal = RefuseRunDispatchStart(
            tenant_id=TENANT,
            run_id=RUN_ID,
            dispatch_id=self.dispatch.dispatch_id,
            claim=claimed.start_claim,
            refused_at=self.env.clock.now(),
        )
        assert self.env.plane.refuse_run_dispatch_start(refusal)

    def revoke(self) -> None:
        build_service(self.env, RecordingExecutor()).revoke(COMMAND)

    def reconcile_for_days(self, days: int) -> None:
        for _ in range(days):
            self.env.clock.advance(timedelta(days=1))
            self.admission.reconcile(self.env.clock.now())


@pytest.fixture
def scenario() -> Iterator[_Scenario]:
    with open_env() as env:
        create_run(env)
        put_units(env, (make_unit("unit-a"),))
        dispatch = reserve_wave(env, ("unit-a",), None)
        probe = _Probe()
        dependencies = AdmissionDependencies(env.plane, probe, env.plane)
        admission = EnvironmentAdmission(dependencies, "prod", LEASE_SECONDS)
        yield _Scenario(env, dispatch, admission, probe)


def _assert_closed_by_revocation(scenario: _Scenario, claim: DispatchStartClaim | None) -> None:
    stored = stored_dispatch(scenario.env)
    assert stored is not None
    assert (stored.state, stored.terminal_outcome) == (
        DispatchState.TERMINAL,
        DispatchOutcome.CANCELED,
    )
    assert (stored.start_claim, stored.canceled_before_send) == (claim, False)


def test_revogacao_antes_do_claim_solta_o_permit_no_reconcile(scenario: _Scenario) -> None:
    scenario.admit()
    scenario.revoke()
    _assert_closed_by_revocation(scenario, None)

    scenario.reconcile_for_days(1)

    assert scenario.permit() is None
    proof = scenario.settlement()
    assert (proof["resolution"], proof["dispatch_id"]) == (
        "CANCEL_BEFORE_SEND",
        scenario.dispatch.dispatch_id,
    )
    assert proof["cancellation"]["start_claim"] is None


def test_outro_tenant_obtem_o_permit_preso_pela_revogacao(scenario: _Scenario) -> None:
    scenario.admit()
    scenario.revoke()

    admitted = scenario.admission.admit(_RIVAL, scenario.env.clock.now())

    assert isinstance(admitted, UnitAdmission)
    permit = scenario.permit()
    assert permit is not None
    assert permit.holder == _RIVAL


def test_revogacao_entre_leitura_e_gravacao_do_claim_impede_o_envio(scenario: _Scenario) -> None:
    scenario.admit()
    before_transaction(scenario.env, "RUNDISPATCH", scenario.revoke)

    assert scenario.claim_start() is None

    _assert_closed_by_revocation(scenario, None)
    scenario.admission.settle(scenario.holder, scenario.env.clock.now())
    assert scenario.permit() is None


def test_claim_entre_leitura_e_gravacao_da_revogacao_retem_o_permit(scenario: _Scenario) -> None:
    scenario.admit()
    claim = scenario.start_claim()
    claimed: list[RunDispatch | None] = []
    before_transaction(scenario.env, "RUNDISPATCH", lambda: claimed.append(scenario.claim_start()))

    with pytest.raises(RetryableBillingError, match="run_cancellation_contended"):
        scenario.revoke()
    scenario.revoke()

    assert claimed[0] is not None
    _assert_closed_by_revocation(scenario, claim)
    before = scenario.permit()
    scenario.reconcile_for_days(5)
    assert scenario.permit() == before
    assert scenario.admission.admit(_RIVAL, scenario.env.clock.now()) == _HELD


def test_claim_depois_da_leitura_do_permit_retem_o_permit(scenario: _Scenario) -> None:
    scenario.admit()
    working = scenario.env.plane.get_run_dispatch

    def _claimed_and_revoked(tenant_id: TenantId, run_id: str) -> RunDispatch | None:
        scenario.env.plane.get_run_dispatch = working
        assert scenario.claim_start() is not None
        scenario.revoke()
        return working(tenant_id, run_id)

    scenario.env.plane.get_run_dispatch = _claimed_and_revoked

    scenario.admission.reconcile(scenario.env.clock.now())

    permit = scenario.permit()
    assert permit is not None
    assert permit.start_state == DispatchState.STARTING


def test_revogacao_com_envio_em_voo_retem_o_permit_mesmo_ausente(scenario: _Scenario) -> None:
    scenario.admit()
    claimed = scenario.claim_start()
    assert claimed is not None
    scenario.revoke()
    _assert_closed_by_revocation(scenario, claimed.start_claim)
    before = scenario.permit()

    scenario.reconcile_for_days(5)

    assert scenario.permit() == before
    assert scenario.env.plane.observe_environment_gate("prod").settlement is None


def test_execucao_viva_de_dispatch_revogado_e_vinculada_e_renovada(scenario: _Scenario) -> None:
    scenario.admit()
    claimed = scenario.claim_start()
    assert claimed is not None
    scenario.revoke()
    _assert_closed_by_revocation(scenario, claimed.start_claim)
    scenario.probe.observation = ExecutionObservation(ExecutionPresence.RUNNING, "exec-1", _HASH)

    scenario.admission.reconcile(scenario.env.clock.now())
    bound = scenario.permit()
    scenario.env.clock.advance(timedelta(seconds=60))
    scenario.admission.reconcile(scenario.env.clock.now())
    renewed = scenario.permit()

    assert bound is not None
    assert renewed is not None
    assert (bound.token, bound.start_state, bound.execution_ref) == (1, "STARTED", "exec-1")
    assert (renewed.token, renewed.execution_ref) == (1, "exec-1")
    lease = timedelta(seconds=LEASE_SECONDS)
    assert renewed.lease_until == scenario.env.clock.now() + lease > bound.lease_until


def test_revogacao_de_envio_recusado_solta_pela_marca(scenario: _Scenario) -> None:
    scenario.admit()
    scenario.refuse_start()
    scenario.revoke()

    scenario.reconcile_for_days(1)

    assert scenario.permit() is None
    assert scenario.settlement()["resolution"] == "START_REFUSED"


def test_admissao_atrasada_de_dispatch_revogado_nao_envia_nem_prende(scenario: _Scenario) -> None:
    scenario.revoke()

    scenario.admit()

    assert scenario.claim_start() is None
    scenario.admission.settle(scenario.holder, scenario.env.clock.now())
    assert scenario.permit() is None


def test_revogacao_com_reserva_vencida_solta_o_permit(scenario: _Scenario) -> None:
    scenario.admit()
    scenario.env.clock.advance(timedelta(seconds=LEASE_SECONDS + 1))
    scenario.revoke()

    scenario.reconcile_for_days(1)

    assert scenario.permit() is None
    stored = stored_dispatch(scenario.env)
    assert stored is not None
    assert stored.canceled_before_send


def test_admissao_repetida_de_reserva_ja_cancelada_nao_prende_o_novo_permit(
    scenario: _Scenario,
) -> None:
    first = scenario.admit()
    scenario.env.clock.advance(timedelta(seconds=LEASE_SECONDS + 1))
    scenario.revoke()
    scenario.admission.reconcile(scenario.env.clock.now())
    assert scenario.permit() is None

    second = scenario.admit()

    assert second.token != first.token
    assert scenario.claim_start() is None
    scenario.admission.settle(scenario.holder, scenario.env.clock.now())
    assert scenario.permit() is None
    proof = scenario.settlement()
    assert proof["token"] == second.token
    assert proof["cancellation"]["start_claim"]["permit_token"] == first.token


@pytest.mark.parametrize("revoked", [False, True])
def test_admissao_atrasada_de_envio_recusado_nao_prende_o_novo_permit(
    scenario: _Scenario, revoked: bool
) -> None:
    first = scenario.admit()
    scenario.refuse_start()
    scenario.admission.reconcile(scenario.env.clock.now())
    assert scenario.permit() is None

    second = scenario.admit()
    assert scenario.claim_start() is None
    if revoked:
        scenario.revoke()
    scenario.admission.settle(scenario.holder, scenario.env.clock.now())

    assert scenario.permit() is None
    proof = scenario.settlement()
    assert (proof["token"], proof["resolution"]) == (second.token, "CANCEL_BEFORE_SEND")
    assert proof["cancellation"]["start_claim"]["permit_token"] == first.token
    assert proof["cancellation"]["terminal_outcome"] == DispatchOutcome.FAILED


def test_admissao_atrasada_de_execucao_encerrada_nao_prende_o_novo_permit(
    scenario: _Scenario,
) -> None:
    scenario.admit()
    assert scenario.claim_start() is not None
    scenario.probe.observation = ExecutionObservation(
        ExecutionPresence.TERMINAL, "exec-1", _HASH, b'{"status":"SUCCEEDED"}'
    )
    scenario.admission.reconcile(scenario.env.clock.now())
    assert scenario.permit() is None

    second = scenario.admit()
    assert scenario.claim_start() is None
    scenario.admission.settle(scenario.holder, scenario.env.clock.now())

    assert scenario.permit() is None
    proof = scenario.settlement()
    assert (proof["token"], proof["resolution"]) == (second.token, "TERMINAL")


@pytest.mark.parametrize("later", [ExecutionPresence.TERMINAL, ExecutionPresence.ABSENT])
def test_probe_atrasado_nao_vincula_execucao_antiga_ao_novo_permit(
    scenario: _Scenario, later: ExecutionPresence
) -> None:
    ended = ExecutionObservation(
        ExecutionPresence.TERMINAL, "exec-1", _HASH, b'{"status":"SUCCEEDED"}'
    )
    scenario.admit()
    assert scenario.claim_start() is not None
    scenario.probe.observation = ended
    scenario.admission.reconcile(scenario.env.clock.now())
    scenario.admit()
    assert scenario.claim_start() is None
    before = scenario.permit()

    scenario.probe.observation = ExecutionObservation(ExecutionPresence.RUNNING, "exec-1", _HASH)
    scenario.admission.settle(scenario.holder, scenario.env.clock.now())
    assert before is not None
    assert scenario.permit() == before

    absent = ExecutionObservation(ExecutionPresence.ABSENT, None)
    scenario.probe.observation = ended if later is ExecutionPresence.TERMINAL else absent
    scenario.admission.reconcile(scenario.env.clock.now())
    assert scenario.permit() is None


def test_reancoragem_durante_a_liberacao_adia_para_o_proximo_reconcile(
    scenario: _Scenario,
) -> None:
    scenario.admit()
    scenario.revoke()
    release = scenario.env.plane.release_unit_permit

    def _reentered(command: Any) -> bool:
        scenario.env.plane.release_unit_permit = release
        scenario.env.clock.advance(timedelta(seconds=1))
        scenario.admit()
        return release(command)

    scenario.env.plane.release_unit_permit = _reentered

    scenario.admission.reconcile(scenario.env.clock.now())
    assert scenario.permit() is not None

    scenario.admission.reconcile(scenario.env.clock.now())
    assert scenario.permit() is None
