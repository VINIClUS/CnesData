"""Testes das ações do livro de cota para callers que compõem transações."""

import json
from dataclasses import replace
from datetime import timedelta
from typing import Any

import pytest

from cnes_domain.billing.core.errors import PermanentBillingError
from cnes_domain.billing.core.models import CapacityKind, ReservationStatus
from cnes_domain.kernel.types import TenantId
from cnes_infra.billing.core.keys import entitlement_snapshot_key
from cnes_infra.billing.quota._dynamodb_quota_items import (
    decode_capacity_reservation,
    decode_run_billing_state,
    encode_capacity_reservation,
    encode_run_billing_state,
    encode_run_lookup,
)
from cnes_infra.billing.quota.dynamodb_quota_actions import (
    CapacityClaim,
    claim_capacity_actions,
    entitlement_guard,
    run_of_lookup,
    stored_companion,
)
from cnes_infra.control_plane.dynamodb_codec import payload
from packages.cnes_infra.tests.billing.billing_factories import NOW, TABLE_NAME
from packages.cnes_infra.tests.billing.quota_support import ACCOUNT, TENANT
from packages.cnes_infra.tests.billing.test_dynamodb_quota_items import (
    capacity,
    reservation,
    unbound_state,
)

CLAIM = CapacityClaim(CapacityKind.AGENT, ACCOUNT, "agent-01", TENANT)
OTHER_TENANT = TenantId("354140")


def _capacity_item(**changes: Any) -> dict[str, Any]:
    return encode_capacity_reservation(capacity(**changes), TENANT)


def test_guarda_de_entitlement_exige_versao_e_snapshot_valido() -> None:
    check = entitlement_guard(TABLE_NAME, ACCOUNT, 7, NOW)["ConditionCheck"]

    pk, sk = entitlement_snapshot_key(ACCOUNT)
    assert check["Key"] == {"pk": {"S": pk}, "sk": {"S": sk}}
    assert check["ConditionExpression"] == "entitlement_version = :version AND valid_until > :now"
    assert check["ExpressionAttributeValues"][":version"] == {"N": "7"}


def test_reserva_reivindicavel_vira_consumida_com_evento_de_consumo() -> None:
    item = _capacity_item()

    actions = claim_capacity_actions(TABLE_NAME, item, CLAIM, NOW)

    assert actions is not None
    put, event = actions

    consumed, owner = decode_capacity_reservation(put["Put"]["Item"])
    assert (consumed.status, owner) == (ReservationStatus.CONSUMED, TENANT)
    assert put["Put"]["ExpressionAttributeValues"][":expected"] == {"S": payload(item)}
    outbox = json.loads(event["Put"]["Item"]["payload"]["S"])
    assert outbox["event_type"] == "quota.consumed"
    assert outbox["payload"] == {
        "billing_account_id": ACCOUNT,
        "reservation_id": "cap-01",
        "kind": CapacityKind.AGENT.value,
        "resource_id": "agent-01",
    }


@pytest.mark.parametrize(
    "changes",
    [
        {"status": ReservationStatus.CONSUMED},
        {"kind": CapacityKind.TENANT},
        {"billing_account_id": "ba_02"},
        {"resource_id": "agent-02"},
        {"expires_at": NOW},
    ],
    ids=["finalizada", "outro_tipo", "outra_conta", "outro_recurso", "vencida"],
)
def test_reserva_que_nao_casa_com_a_reivindicacao_nao_e_consumida(changes: dict[str, Any]) -> None:
    assert claim_capacity_actions(TABLE_NAME, _capacity_item(**changes), CLAIM, NOW) is None


def test_reserva_ausente_ou_de_outro_dono_nao_e_consumida() -> None:
    foreign = encode_capacity_reservation(capacity(), OTHER_TENANT)

    assert claim_capacity_actions(TABLE_NAME, None, CLAIM, NOW) is None
    assert claim_capacity_actions(TABLE_NAME, foreign, CLAIM, NOW) is None


def test_reivindicacao_sem_dono_aceita_a_reserva_de_qualquer_tenant() -> None:
    foreign = encode_capacity_reservation(capacity(), OTHER_TENANT)
    anyone = replace(CLAIM, owner=None)

    assert claim_capacity_actions(TABLE_NAME, foreign, anyone, NOW) is not None


def test_companion_lido_guarda_e_substitui_condicionado_ao_item_lido() -> None:
    state = unbound_state()
    item = encode_run_billing_state(state)
    updated = replace(state, fencing_token=state.fencing_token + 1)

    companion = stored_companion(item)
    check = companion.guard(TABLE_NAME)["ConditionCheck"]
    put = companion.replace(TABLE_NAME, updated)["Put"]

    assert companion.state == state
    assert check["ExpressionAttributeValues"][":expected"] == item["payload"]
    assert decode_run_billing_state(put["Item"]) == updated
    assert put["ExpressionAttributeValues"][":expected"] == {"S": payload(item)}


def test_lookup_devolve_tenant_e_run_da_conta() -> None:
    item = encode_run_lookup(unbound_state(), reservation())

    assert run_of_lookup(item, ACCOUNT) == (TENANT, unbound_state().run_id)


@pytest.mark.parametrize("corrupt", ["outra_conta", "payload", "entidade"])
def test_lookup_de_outra_conta_ou_malformado_e_corrompido(corrupt: str) -> None:
    item = encode_run_lookup(unbound_state(), reservation())
    account = "ba_02" if corrupt == "outra_conta" else ACCOUNT
    if corrupt == "payload":
        item = {**item, "payload": {"S": "{"}}
    if corrupt == "entidade":
        item = {**item, "entity": {"S": "OUTRA"}}

    with pytest.raises(PermanentBillingError, match="billing_item_corrupt"):
        run_of_lookup(item, account)


def test_reserva_reivindicada_vencida_por_um_instante_nao_e_consumida() -> None:
    item = _capacity_item(expires_at=NOW + timedelta(microseconds=1))

    assert claim_capacity_actions(TABLE_NAME, item, CLAIM, NOW) is not None
    assert claim_capacity_actions(TABLE_NAME, item, CLAIM, NOW + timedelta(seconds=1)) is None
