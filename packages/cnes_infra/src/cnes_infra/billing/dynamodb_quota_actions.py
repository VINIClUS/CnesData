"""Ações do livro de cota sobre itens já lidos, para callers que compõem a transação."""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import TYPE_CHECKING

from cnes_domain.billing.models import ReservationStatus
from cnes_domain.kernel import parse_tenant_id
from cnes_infra.billing._dynamodb_quota_items import (
    RUN_LOOKUP_ENTITY,
    SnapshotExpectation,
    decode_capacity_reservation,
    decode_run_billing_state,
    encode_run_billing_state,
    snapshot_check,
)
from cnes_infra.billing.dynamodb_items import corrupt_item
from cnes_infra.billing.dynamodb_quota_capacity import CapacityTransition, transition_actions
from cnes_infra.billing.keys import run_lookup_key
from cnes_infra.control_plane.dynamodb_codec import check_action, payload, put_action

if TYPE_CHECKING:
    from datetime import datetime

    from cnes_domain.billing.execution import RunBillingState
    from cnes_domain.billing.models import CapacityKind, CapacityReservation
    from cnes_domain.kernel import TenantId
    from cnes_infra.control_plane.dynamodb_codec import Action, Item

_DECODE_ERRORS = (KeyError, TypeError, ValueError, AttributeError)


@dataclass(frozen=True, slots=True)
class StoredCompanion:
    """Companion de billing do run como foi lido; o item ancora guarda e compare-and-set."""

    item: Item
    state: RunBillingState

    def guard(self, table_name: str) -> Action:
        """Returns: ConditionCheck do companion inalterado desde a leitura."""
        return check_action(table_name, self.item)

    def replace(self, table_name: str, updated: RunBillingState) -> Action:
        """Returns: Put do companion atualizado, condicionado ao item lido."""
        return put_action(table_name, encode_run_billing_state(updated), payload(self.item))


@dataclass(frozen=True, slots=True)
class CapacityClaim:
    """Reivindicação de uma reserva de capacidade; owner None aceita qualquer tenant dono."""

    kind: CapacityKind
    billing_account_id: str
    resource_id: str
    owner: TenantId | None


def stored_companion(item: Item) -> StoredCompanion:
    """Raises: PermanentBillingError: companion corrompido ou com chave divergente."""
    return StoredCompanion(item, decode_run_billing_state(item))


def entitlement_guard(
    table_name: str, billing_account_id: str, version: int, at: datetime
) -> Action:
    """Returns: ConditionCheck do snapshot na versão esperada e ainda válido em `at`."""
    expected = SnapshotExpectation(billing_account_id, version, None)
    return snapshot_check(table_name, expected, at)


def _claimable(
    reservation: CapacityReservation, owner: TenantId, claim: CapacityClaim, at: datetime
) -> bool:
    return all(
        (
            reservation.status is ReservationStatus.RESERVED,
            reservation.kind is claim.kind,
            reservation.billing_account_id == claim.billing_account_id,
            reservation.resource_id == claim.resource_id,
            claim.owner in (None, owner),
            reservation.expires_at > at,
        )
    )


def claim_capacity_actions(
    table_name: str, item: Item | None, claim: CapacityClaim, at: datetime
) -> tuple[Action, ...] | None:
    """Consome a reserva de capacidade lida quando ela casa com a reivindicação.

    Returns: Put RESERVED->CONSUMED e evento quota.consumed; None se ausente ou sem casar.
    Raises: PermanentBillingError: reserva corrompida.
    """
    if item is None:
        return None
    reservation, owner = decode_capacity_reservation(item)
    if not _claimable(reservation, owner, claim, at):
        return None
    consumed = CapacityTransition(ReservationStatus.CONSUMED, at)
    return transition_actions(table_name, item, consumed)


def run_of_lookup(item: Item, billing_account_id: str) -> tuple[TenantId, str]:
    """Returns: tenant e run do lookup da conta.

    Raises: PermanentBillingError: lookup corrompido ou de outra conta.
    """
    try:
        data = json.loads(item["payload"]["S"])
        tenant_id, run_id = parse_tenant_id(data["tenant_id"]), data["run_id"]
        identity = (
            item["entity"]["S"],
            data["billing_account_id"],
            item["pk"]["S"],
            item["sk"]["S"],
        )
        key = run_lookup_key(billing_account_id, tenant_id, run_id)
        if identity == (RUN_LOOKUP_ENTITY, billing_account_id, *key):
            return tenant_id, run_id
    except _DECODE_ERRORS as error:
        raise corrupt_item(RUN_LOOKUP_ENTITY) from error
    raise corrupt_item(RUN_LOOKUP_ENTITY)
