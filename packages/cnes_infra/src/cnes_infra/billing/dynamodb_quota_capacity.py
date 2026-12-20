"""Reservas de capacidade (tenant e agente) do livro de cota."""

from dataclasses import dataclass, replace
from datetime import datetime, timedelta
from typing import Any

from cnes_domain.billing.commands import (
    CapacityReservationCommand,
    ConsumeCapacityCommand,
    ReleaseCapacityCommand,
)
from cnes_domain.billing.errors import (
    EntitlementDenied,
    PermanentBillingError,
    QuotaExceeded,
    RetryableBillingError,
)
from cnes_domain.billing.models import (
    CapacityReservation,
    EntitlementSnapshot,
    ReservationStatus,
)
from cnes_domain.billing.ports import ClockPort
from cnes_domain.control_plane.entities import IdempotencyRecord
from cnes_domain.types import TenantId
from cnes_infra.billing._dynamodb_quota_items import (
    CAPACITY_COUNTERS,
    CAPACITY_SCOPE,
    IDEMPOTENCY_TTL,
    ReplayQuery,
    SnapshotExpectation,
    any_present,
    capacity_update,
    collision_keys,
    decode_capacity_reservation,
    decode_capacity_result,
    encode_capacity_reservation,
    idempotency_put,
    quota_event,
    read_replay,
    require_commit_access,
    settle_usage_update,
    snapshot_check,
    usage_counter,
)
from cnes_infra.billing.dynamodb_items import (
    decode_snapshot,
    deterministic_id,
    get_item,
    outbox_item,
    put_new,
    transact,
)
from cnes_infra.billing.dynamodb_quota_counters import CAPACITY_NOT_SEEDED, log_not_seeded
from cnes_infra.billing.keys import (
    Key,
    capacity_reservation_key,
    capacity_usage_key,
    entitlement_snapshot_key,
)
from cnes_infra.control_plane.dynamodb_codec import Action, Item, payload, put_action
from cnes_infra.control_plane.dynamodb_keys import idempotency_key

CAPACITY_RESERVATION_TTL = timedelta(minutes=15)
_MAX_ATTEMPTS = 3
_CONTENDED = "capacity_reservation_contended"
_EVENT_TYPES = {
    ReservationStatus.CONSUMED: "quota.consumed",
    ReservationStatus.RELEASED: "quota.released",
}


@dataclass(frozen=True, slots=True)
class CapacityTransition:
    target: ReservationStatus
    at: datetime
    reason_code: str | None = None
    guards: tuple[Action, ...] = ()


def _event_payload(
    reservation: CapacityReservation, reason_code: str | None
) -> dict[str, str | int]:
    data: dict[str, str | int] = {
        "billing_account_id": reservation.billing_account_id,
        "reservation_id": reservation.reservation_id,
        "kind": reservation.kind.value,
        "resource_id": reservation.resource_id,
    }
    if reason_code is not None:
        data["reason_code"] = reason_code
    return data


def _new_reservation(command: CapacityReservationCommand, now: datetime) -> CapacityReservation:
    account = command.billing_account_id
    return CapacityReservation(
        reservation_id=deterministic_id(
            CAPACITY_SCOPE, account, command.tenant_id, command.idempotency_key
        ),
        billing_account_id=account,
        resource_id=command.resource_id,
        kind=command.kind,
        status=ReservationStatus.RESERVED,
        created_at=now,
        expires_at=now + CAPACITY_RESERVATION_TTL,
    )


def _exceeded(command: CapacityReservationCommand) -> QuotaExceeded:
    return QuotaExceeded(f"reason=max_{command.kind.value}s_exceeded limit={command.limit}")


def _identity(command: CapacityReservationCommand) -> tuple[TenantId, str, str]:
    return command.tenant_id, CAPACITY_SCOPE, command.idempotency_key


def _decided(current: CapacityReservation, target: ReservationStatus) -> bool:
    if current.status is ReservationStatus.RELEASED and target is ReservationStatus.CONSUMED:
        raise PermanentBillingError("capacity_reservation_released")
    return current.status is target


class CapacityReservations:
    """Reserva, consumo e liberação dos slots de tenant e agente da conta."""

    def __init__(self, client: Any, table_name: str, clock: ClockPort) -> None:
        self._client = client
        self._table = table_name
        self._clock = clock

    def reserve_capacity(self, command: CapacityReservationCommand) -> CapacityReservation:
        """Reserva um slot de tenant ou agente de forma idempotente.

        Args: command: reserva com limite e versão do entitlement.
        Returns: Reserva de capacidade gravada.
        Raises: QuotaExceeded, EntitlementDenied, IdempotencyConflict.
        """
        now = self._clock()
        query = ReplayQuery(_identity(command), command.request_hash, now)
        replay = read_replay(self._client, self._table, query)
        if replay.stored is not None:
            return self._replayed(replay.stored)
        if command.limit is not None and command.limit < 1:
            raise _exceeded(command)
        self._require_entitled(command, now)
        reservation = _new_reservation(command, now)
        actions = self._reserve_actions(command, reservation, replay.expired)
        if transact(self._client, actions):
            return reservation
        collisions = collision_keys(actions, idempotency_key(*query.identity))
        return self._classify_reserve_failure(command, query, collisions)

    def consume_capacity(self, command: ConsumeCapacityCommand) -> CapacityReservation:
        """Confirma o uso da reserva de capacidade sem alterar o contador.

        Args: command: conta, reserva e instante do consumo.
        Returns: Reserva consumida.
        Raises: PermanentBillingError, RetryableBillingError.
        """
        change = CapacityTransition(ReservationStatus.CONSUMED, command.consumed_at)
        return self._settle_capacity(command.billing_account_id, command.reservation_id, change)

    def release_capacity(self, command: ReleaseCapacityCommand) -> CapacityReservation:
        """Libera a reserva de capacidade devolvendo o slot uma única vez.

        Args: command: conta, reserva, instante e motivo.
        Returns: Reserva liberada.
        Raises: PermanentBillingError, RetryableBillingError.
        """
        change = CapacityTransition(
            ReservationStatus.RELEASED, command.released_at, command.reason_code
        )
        return self._settle_capacity(command.billing_account_id, command.reservation_id, change)

    def _replayed(self, stored: Item) -> CapacityReservation:
        recorded = decode_capacity_result(stored)
        key = capacity_reservation_key(recorded.billing_account_id, recorded.reservation_id)
        current = get_item(self._client, self._table, key, True)
        return recorded if current is None else decode_capacity_reservation(current)[0]

    def _current_snapshot(self, account: str) -> EntitlementSnapshot | None:
        item = get_item(self._client, self._table, entitlement_snapshot_key(account), True)
        return None if item is None else decode_snapshot(item, account)

    def _require_entitled(self, command: CapacityReservationCommand, now: datetime) -> None:
        snapshot = self._current_snapshot(command.billing_account_id)
        if snapshot is None or snapshot.entitlement_version != command.entitlement_version:
            raise EntitlementDenied("reason=snapshot_changed")
        require_commit_access(snapshot, now)

    def _reserve_actions(
        self,
        command: CapacityReservationCommand,
        reservation: CapacityReservation,
        expired: Item | None,
    ) -> tuple[Action, ...]:
        account, tenant = command.billing_account_id, command.tenant_id
        now = reservation.created_at
        counter = CAPACITY_COUNTERS[command.kind]
        ceiling = None if command.limit is None else command.limit - 1
        expected = SnapshotExpectation(account, command.entitlement_version, None)
        record = IdempotencyRecord(
            tenant_id=tenant,
            scope=CAPACITY_SCOPE,
            key=command.idempotency_key,
            request_hash=command.request_hash,
            status="COMPLETED",
            resource_id=reservation.reservation_id,
            created_at=now,
            expires_at=now + IDEMPOTENCY_TTL,
        )
        event = quota_event(
            "quota.reserved", tenant, _event_payload(reservation, None), now
        )
        return (
            snapshot_check(self._table, expected, now),
            capacity_update(self._table, capacity_usage_key(account), counter, ceiling),
            put_new(self._table, encode_capacity_reservation(reservation, tenant)),
            idempotency_put(self._table, record, reservation, expired),
            put_new(self._table, outbox_item(event)),
        )

    def _classify_reserve_failure(
        self,
        command: CapacityReservationCommand,
        query: ReplayQuery,
        collisions: tuple[Key, ...],
    ) -> CapacityReservation:
        replay = read_replay(self._client, self._table, query)
        if replay.stored is not None:
            return self._replayed(replay.stored)
        now = self._clock()
        account = command.billing_account_id
        snapshot = self._current_snapshot(account)
        if (
            snapshot is None
            or snapshot.entitlement_version != command.entitlement_version
            or snapshot.valid_until <= now
        ):
            raise EntitlementDenied("reason=snapshot_changed")
        usage = get_item(self._client, self._table, capacity_usage_key(account), True)
        attribute = CAPACITY_COUNTERS[command.kind]
        if usage is None or attribute not in usage:
            log_not_seeded(account, command.kind.value)
            raise EntitlementDenied(f"reason={CAPACITY_NOT_SEEDED}")
        counter = usage_counter(usage, attribute)
        if command.limit is not None and counter >= command.limit:
            raise _exceeded(command)
        if any_present(self._client, self._table, collisions):
            raise PermanentBillingError("capacity_reservation_conflict")
        raise RetryableBillingError(_CONTENDED)

    def _settle_capacity(
        self, account: str, reservation_id: str, change: CapacityTransition
    ) -> CapacityReservation:
        key = capacity_reservation_key(account, reservation_id)
        for _ in range(_MAX_ATTEMPTS):
            item = get_item(self._client, self._table, key, True)
            if item is None:
                raise PermanentBillingError("capacity_reservation_missing")
            current, _tenant = decode_capacity_reservation(item)
            if _decided(current, change.target):
                return current
            if self.transition(item, change):
                return replace(current, status=change.target)
        raise RetryableBillingError(_CONTENDED)

    def transition(self, item: Item, change: CapacityTransition) -> bool:
        """Returns: True se a transição da reserva de capacidade gravou; False se falhou."""
        return transact(self._client, transition_actions(self._table, item, change))


def transition_actions(table: str, item: Item, change: CapacityTransition) -> tuple[Action, ...]:
    """Returns: Put condicionado da reserva, contador se RELEASED, evento e guardas."""
    current, tenant = decode_capacity_reservation(item)
    updated = replace(current, status=change.target)
    account = current.billing_account_id
    actions = [put_action(table, encode_capacity_reservation(updated, tenant), payload(item))]
    if change.target is ReservationStatus.RELEASED:
        counter = CAPACITY_COUNTERS[current.kind]
        actions.append(settle_usage_update(table, capacity_usage_key(account), {counter: -1}))
    event = quota_event(
        _EVENT_TYPES[change.target],
        tenant,
        _event_payload(current, change.reason_code),
        change.at,
    )
    actions.append(put_new(table, outbox_item(event)))
    return (*actions, *change.guards)
