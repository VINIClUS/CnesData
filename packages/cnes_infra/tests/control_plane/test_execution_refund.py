"""Devolução da tentativa recusada: uma transação com a liberação do permit, uma vez só."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

import pytest
from botocore.exceptions import ClientError

from cnes_domain.control_plane.commands import RefuseRunDispatchStart
from cnes_domain.control_plane.errors import Conflict
from cnes_domain.environment_gate.execution_quota import (
    AttemptOutcome,
    AttemptStatus,
    ConsumeExecutionAttempt,
    execution_period,
)
from cnes_domain.environment_gate.gate import AcquireUnitPermit, AttemptRefund, ReleaseUnitPermit
from cnes_infra.control_plane.dynamodb_keys import item_key
from cnes_infra.control_plane_store.dynamodb_environment_gate import attempts_key, semaphore_key
from packages.cnes_infra.tests.control_plane.test_dynamodb_adapter import _TABLE_NAME
from packages.cnes_infra.tests.control_plane.test_dynamodb_promotion_snapshot import NOW, seed
from packages.cnes_infra.tests.control_plane.test_dynamodb_promotion_snapshot import (
    ddb as dynamodb_fixture,
)
from packages.cnes_infra.tests.control_plane.test_environment_gate import _raise

if TYPE_CHECKING:
    from cnes_domain.environment_gate.gate import PermitHolder
    from cnes_infra.control_plane_store.dynamodb_adapter import DynamoDBControlPlane
    from packages.cnes_infra.tests.control_plane.test_environment_gate import ScriptedClient

ddb = dynamodb_fixture
MONTH = execution_period(NOW)
PREVIOUS = datetime(2020, 1, 31, tzinfo=UTC)
OTHER_ID = "fedcba9876543210"
type _Refused = tuple[DynamoDBControlPlane, ScriptedClient, PermitHolder]


def _consume(
    dispatch_id: str, *, now: datetime = NOW, token: int | None = None
) -> ConsumeExecutionAttempt:
    return ConsumeExecutionAttempt("prod", execution_period(now), dispatch_id, now, token=token)


def _item(client: ScriptedClient, key: tuple[str, str]) -> dict[str, Any]:
    found = client.client.get_item(TableName=_TABLE_NAME, Key=item_key(*key), ConsistentRead=True)
    return found.get("Item", {})


def _month(client: ScriptedClient, period: str = MONTH) -> tuple[int, set[str]]:
    item = _item(client, attempts_key("prod", period))
    counted = item.get("dispatch_ids", {"SS": []})["SS"]
    return int(item.get("attempts", {"N": "0"})["N"]), set(counted)


def _release(holder: PermitHolder, period: str = MONTH) -> ReleaseUnitPermit:
    refund = AttemptRefund(period, holder.dispatch_id)
    proof = b'{"resolution":"START_REFUSED"}\n'
    return ReleaseUnitPermit("prod", 1, NOW, NOW, 1, "START_REFUSED", proof, refund)


def _refuse(ddb: Any, period: str | None) -> _Refused:
    adapter, client = ddb
    dispatch, holder, _permit, claim, start = seed(adapter)
    assert adapter.claim_run_dispatch_start(start) is not None
    command = RefuseRunDispatchStart(
        tenant_id=dispatch.tenant_id,
        run_id=dispatch.run_id,
        dispatch_id=dispatch.dispatch_id,
        claim=claim,
        refused_at=NOW,
        attempt_period=period,
    )
    assert adapter.refuse_run_dispatch_start(command)
    return adapter, client, holder


@pytest.fixture
def refused(ddb: Any) -> _Refused:
    adapter, client, holder = _refuse(ddb, MONTH)
    adapter.consume_execution_attempt(_consume(holder.dispatch_id, token=1))
    adapter.consume_execution_attempt(_consume(OTHER_ID))
    client.calls.clear()
    return adapter, client, holder


def test_liberar_recusa_devolve_a_tentativa_na_mesma_transacao(refused: _Refused) -> None:
    adapter, client, holder = refused

    assert adapter.release_unit_permit(_release(holder)) is True

    assert client.operations() == ["transact_write_items"]
    assert len(client.requests("transact_write_items")[0]["TransactItems"]) == 2
    assert _month(client) == (1, {OTHER_ID})
    assert adapter.observe_environment_gate("prod").permit is None
    assert "attempt_period" not in _item(client, semaphore_key("prod"))


def test_replay_da_liberacao_nao_devolve_de_novo(refused: _Refused) -> None:
    adapter, client, holder = refused
    assert adapter.release_unit_permit(_release(holder)) is True

    assert [adapter.release_unit_permit(_release(holder)) for _ in range(3)] == [False] * 3

    assert _month(client) == (1, {OTHER_ID})


def test_devolver_a_unica_tentativa_deixa_o_mes_legivel_para_o_proximo_consumo(ddb: Any) -> None:
    adapter, client, holder = _refuse(ddb, MONTH)
    adapter.consume_execution_attempt(_consume(holder.dispatch_id, token=1))

    assert adapter.release_unit_permit(_release(holder)) is True

    assert _month(client) == (0, set())
    # A caller of the previous version sends no token and must still read and count the month.
    outcome = adapter.consume_execution_attempt(_consume(OTHER_ID))
    assert outcome == AttemptOutcome(AttemptStatus.COUNTED, 1, 200)
    assert _month(client) == (1, {OTHER_ID})


def test_consumo_atrasado_do_permit_devolvido_nao_conta(refused: _Refused) -> None:
    adapter, client, holder = refused
    adapter.release_unit_permit(_release(holder))

    late = adapter.consume_execution_attempt(_consume(holder.dispatch_id, token=1))
    following = adapter.consume_execution_attempt(_consume("0" * 16, token=2))

    assert late == AttemptOutcome(AttemptStatus.REFUNDED, 1, 200)
    assert following == AttemptOutcome(AttemptStatus.COUNTED, 2, 200)
    assert _month(client) == (2, {OTHER_ID, "0" * 16})


def test_dispatch_contado_em_dois_meses_devolve_so_no_mes_do_envio(ddb: Any) -> None:
    adapter, client, holder = _refuse(ddb, MONTH)
    adapter.consume_execution_attempt(_consume(holder.dispatch_id, now=PREVIOUS))
    adapter.consume_execution_attempt(_consume(holder.dispatch_id))

    assert adapter.release_unit_permit(_release(holder)) is True

    assert _month(client, execution_period(PREVIOUS)) == (1, {holder.dispatch_id})
    assert _month(client) == (0, set())


def test_recusa_sem_tentativa_no_mes_libera_sem_deixar_o_contador_negativo(ddb: Any) -> None:
    adapter, client, holder = _refuse(ddb, MONTH)

    assert adapter.release_unit_permit(_release(holder)) is True

    assert adapter.observe_environment_gate("prod").permit is None
    assert _item(client, attempts_key("prod", MONTH)) == {}


def test_recusa_nao_contada_preserva_a_tentativa_de_outro_dispatch(ddb: Any) -> None:
    adapter, client, holder = _refuse(ddb, MONTH)
    adapter.consume_execution_attempt(_consume(OTHER_ID))

    assert adapter.release_unit_permit(_release(holder)) is True

    assert _month(client) == (1, {OTHER_ID})


def test_envio_sem_a_marca_de_recusa_nao_libera_nem_devolve(ddb: Any) -> None:
    adapter, client = ddb
    _dispatch, holder, _permit, _claim, start = seed(adapter)
    assert adapter.claim_run_dispatch_start(start) is not None
    adapter.consume_execution_attempt(_consume(holder.dispatch_id, token=1))
    client.client.update_item(
        TableName=_TABLE_NAME,
        Key=item_key(*semaphore_key("prod")),
        UpdateExpression="SET attempt_period = :month",
        ExpressionAttributeValues={":month": {"S": MONTH}},
    )
    sending = adapter.observe_environment_gate("prod").permit
    assert (sending.start_state, sending.attempt_period) == ("STARTING", MONTH)

    assert adapter.release_unit_permit(_release(holder)) is False

    assert adapter.observe_environment_gate("prod").permit == sending
    assert _month(client) == (1, {holder.dispatch_id})


def test_contador_zerado_com_dispatch_listado_nao_fica_negativo(ddb: Any) -> None:
    adapter, client, holder = _refuse(ddb, MONTH)
    corrupted = {
        **item_key(*attempts_key("prod", MONTH)),
        "attempts": {"N": "0"},
        "dispatch_ids": {"SS": [holder.dispatch_id]},
    }
    client.client.put_item(TableName=_TABLE_NAME, Item=corrupted)

    assert adapter.release_unit_permit(_release(holder)) is True

    assert _month(client) == (0, {holder.dispatch_id})


@pytest.mark.parametrize(("period", "stored"), [(MONTH, MONTH), (None, None)])
def test_marca_substitui_o_mes_deixado_por_versao_anterior(
    ddb: Any, period: str | None, stored: str | None
) -> None:
    adapter, client = ddb
    client.client.put_item(
        TableName=_TABLE_NAME,
        Item={**item_key(*semaphore_key("prod")), "attempt_period": {"S": "2020-01"}},
    )

    _refuse(ddb, period)

    permit = adapter.observe_environment_gate("prod").permit
    assert permit is not None
    assert (permit.start_state, permit.attempt_period) == ("REFUSED", stored)


def test_conflito_transacional_e_retentado_e_devolve_uma_vez(refused: _Refused) -> None:
    adapter, client, holder = refused
    conflict = _raise("TransactionCanceledException", "None", "TransactionConflict")
    client.inject("transact_write_items", conflict, conflict)

    assert adapter.release_unit_permit(_release(holder)) is True

    assert client.operations() == ["transact_write_items"] * 3
    assert _month(client) == (1, {OTHER_ID})


def test_conflito_persistente_mantem_permit_e_tentativa_para_a_proxima_passada(
    refused: _Refused,
) -> None:
    adapter, client, holder = refused
    conflict = _raise("TransactionCanceledException", "TransactionConflict", "None")
    client.inject("transact_write_items", conflict, conflict, conflict)

    with pytest.raises(Conflict):
        adapter.release_unit_permit(_release(holder))

    assert adapter.observe_environment_gate("prod").permit is not None
    assert _month(client) == (2, {OTHER_ID, holder.dispatch_id})
    assert adapter.release_unit_permit(_release(holder)) is True
    assert _month(client) == (1, {OTHER_ID})


def test_erro_do_banco_propaga_sem_liberar_nem_devolver(refused: _Refused) -> None:
    adapter, client, holder = refused
    client.inject("transact_write_items", _raise("ThrottlingException"))

    with pytest.raises(ClientError, match="ThrottlingException"):
        adapter.release_unit_permit(_release(holder))

    assert client.operations() == ["transact_write_items"]
    assert adapter.observe_environment_gate("prod").permit is not None
    assert _month(client) == (2, {OTHER_ID, holder.dispatch_id})


def test_transacao_negada_pelo_iam_libera_o_permit_sem_devolver(refused: _Refused) -> None:
    adapter, client, holder = refused
    client.inject("transact_write_items", _raise("AccessDeniedException"))

    assert adapter.release_unit_permit(_release(holder)) is True

    assert client.operations() == ["transact_write_items", "update_item"]
    assert adapter.observe_environment_gate("prod").permit is None
    assert _month(client) == (2, {OTHER_ID, holder.dispatch_id})


def test_liberacao_atrasada_nao_devolve_a_tentativa_do_dono_seguinte(refused: _Refused) -> None:
    adapter, client, holder = refused
    adapter.release_unit_permit(_release(holder))
    following = type(holder)(holder.tenant_id, "run-next", OTHER_ID)
    adapter.acquire_unit_permit(AcquireUnitPermit("prod", following, NOW, 300))

    assert adapter.release_unit_permit(_release(holder)) is False

    permit = adapter.observe_environment_gate("prod").permit
    assert permit is not None
    assert permit.holder == following
    assert _month(client) == (1, {OTHER_ID})
