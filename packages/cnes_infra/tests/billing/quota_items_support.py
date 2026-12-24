"""Itens gravados do livro de cota para os testes dos chamadores semearem e inspecionarem."""

from typing import Any

from cnes_domain.billing.core.execution import RunBillingState
from cnes_domain.billing.core.models import CapacityReservation, QuotaReservation
from cnes_domain.kernel.types import TenantId
from cnes_infra.billing.quota._dynamodb_quota_items import (
    decode_capacity_reservation,
    decode_reservation,
    encode_capacity_reservation,
    encode_reservation,
    encode_run_billing_state,
)


def put_companion(client: Any, table: str, state: RunBillingState) -> None:
    client.put_item(TableName=table, Item=encode_run_billing_state(state))


def put_reservation(
    client: Any, table: str, reservation: QuotaReservation, tenant_id: TenantId
) -> None:
    client.put_item(TableName=table, Item=encode_reservation(reservation, tenant_id))


def capacity_item(reservation: CapacityReservation, tenant_id: TenantId) -> dict[str, Any]:
    return encode_capacity_reservation(reservation, tenant_id)


def reservation_of(item: dict[str, Any]) -> QuotaReservation:
    return decode_reservation(item)[0]


def capacity_of(item: dict[str, Any]) -> CapacityReservation:
    return decode_capacity_reservation(item)[0]
