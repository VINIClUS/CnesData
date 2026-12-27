"""Marca da recusa no semáforo: só o claim vivo, sem execução, a grava; replay é idempotente."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

import pytest
from botocore.exceptions import ClientError

from cnes_domain.control_plane.commands import RefuseRunDispatchStart
from cnes_domain.environment_gate.gate import (
    REFUSED_START_STATE,
    AcquireUnitPermit,
    BindUnitPermit,
    PermitHolder,
    ReleaseUnitPermit,
)
from packages.cnes_infra.tests.control_plane.test_dynamodb_promotion_snapshot import NOW, seed
from packages.cnes_infra.tests.control_plane.test_dynamodb_promotion_snapshot import (
    ddb as dynamodb_fixture,
)

if TYPE_CHECKING:
    from cnes_domain.control_plane.commands import ClaimRunDispatchStart
    from cnes_domain.environment_gate.gate import UnitPermit
    from cnes_infra.control_plane_store.dynamodb_adapter import DynamoDBControlPlane

ddb = dynamodb_fixture
type _Sent = tuple[DynamoDBControlPlane, RefuseRunDispatchStart]


def _refusal(command: ClaimRunDispatchStart) -> RefuseRunDispatchStart:
    return RefuseRunDispatchStart(
        tenant_id=command.tenant_id,
        run_id=command.run_id,
        dispatch_id=command.dispatch_id,
        claim=command.claim,
        refused_at=NOW,
    )


def _permit(adapter: DynamoDBControlPlane) -> UnitPermit:
    permit = adapter.observe_environment_gate("prod").permit
    assert permit is not None
    return permit


@pytest.fixture
def sent(ddb: Any) -> _Sent:
    adapter, _ = ddb
    *_, claim = seed(adapter)
    assert adapter.claim_run_dispatch_start(claim) is not None
    return adapter, _refusal(claim)


def test_recusa_marca_o_semaforo_sem_fechar_o_dispatch(sent: _Sent) -> None:
    adapter, command = sent
    dispatch = adapter.get_run_dispatch(command.tenant_id, command.run_id)

    assert adapter.refuse_run_dispatch_start(command)
    assert adapter.refuse_run_dispatch_start(command)

    assert _permit(adapter).start_state == REFUSED_START_STATE
    assert adapter.get_run_dispatch(command.tenant_id, command.run_id) == dispatch


@pytest.mark.parametrize(
    "change", [{"permit_token": 99}, {"generation": 2}, {"request_sha256": "f" * 64}]
)
def test_recusa_de_outro_claim_nao_marca_o_semaforo(sent: _Sent, change: dict[str, Any]) -> None:
    adapter, command = sent
    original = _permit(adapter)
    other = command.model_copy(update={"claim": command.claim.model_copy(update=change)})

    assert not adapter.refuse_run_dispatch_start(other)
    assert _permit(adapter) == original


def test_recusa_nao_marca_permit_com_execucao_vinculada(sent: _Sent) -> None:
    adapter, command = sent
    token = command.claim.permit_token
    assert adapter.bind_unit_permit(BindUnitPermit("prod", token, "exec-a", NOW))

    assert not adapter.refuse_run_dispatch_start(command)
    assert _permit(adapter).start_state == "STARTED"


def test_recusa_nao_marca_envio_que_nao_foi_reivindicado(ddb: Any) -> None:
    adapter, _ = ddb
    dispatch, _, unclaimed, claim, start = seed(adapter)
    assert adapter.release_unit_permit(ReleaseUnitPermit("prod", unclaimed.token, NOW, NOW))
    holder = PermitHolder(
        dispatch.tenant_id,
        dispatch.run_id,
        dispatch.dispatch_id,
        claim.generation,
        claim.request_sha256,
    )
    assert adapter.acquire_unit_permit(AcquireUnitPermit("prod", holder, NOW, 300)).permit
    original = _permit(adapter)
    assert original.start_state == "RESERVED"
    same_claim = claim.model_copy(update={"permit_token": original.token})

    refusal = _refusal(start.model_copy(update={"claim": same_claim}))
    assert not adapter.refuse_run_dispatch_start(refusal)
    assert _permit(adapter) == original


def _canceled(reason: str) -> ClientError:
    response: Any = {
        "Error": {"Code": "TransactionCanceledException"},
        "CancellationReasons": [{"Code": reason}],
    }
    return ClientError(response, "TransactWriteItems")


@pytest.mark.parametrize(("contended", "recorded"), [(1, True), (5, False)])
def test_recusa_repete_a_gravacao_em_conflito_de_transacao(
    sent: _Sent, monkeypatch: pytest.MonkeyPatch, contended: int, recorded: bool
) -> None:
    adapter, command = sent
    transact = adapter._transact
    failures = [_canceled("TransactionConflict")] * contended

    def contend(actions: Any) -> None:
        if failures:
            raise failures.pop()
        transact(actions)

    monkeypatch.setattr(adapter, "_transact", contend)

    assert adapter.refuse_run_dispatch_start(command) is recorded
    assert (_permit(adapter).start_state == REFUSED_START_STATE) is recorded


def test_recusa_propaga_erro_que_nao_e_conflito(
    sent: _Sent, monkeypatch: pytest.MonkeyPatch
) -> None:
    adapter, command = sent

    def throttle(_actions: Any) -> None:
        raise _canceled("ThrottlingError")

    monkeypatch.setattr(adapter, "_transact", throttle)

    with pytest.raises(ClientError):
        adapter.refuse_run_dispatch_start(command)
