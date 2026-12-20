"""Run sem medição no livro de cota: Run, companion, idempotência e evento em uma transação."""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from cnes_domain.billing.errors import PermanentBillingError, RetryableBillingError
from cnes_domain.control_plane.entities import OutboxEvent
from cnes_infra.billing._dynamodb_quota_items import (
    RUN_SCOPE,
    ReplayQuery,
    any_present,
    collision_keys,
    encode_run_billing_state,
    idempotency_put,
    read_replay,
)
from cnes_infra.billing.dynamodb_items import (
    decode_idempotency_record,
    deterministic_id,
    outbox_item,
    put_new,
    transact,
)
from cnes_infra.billing.dynamodb_quota import canonical_run, idempotency_record, run_billing_state
from cnes_infra.control_plane.dynamodb_keys import idempotency_key
from cnes_infra.control_plane.dynamodb_run_codec import run_dependency_actions, run_item

if TYPE_CHECKING:
    from collections.abc import Callable
    from datetime import datetime

    from cnes_domain.billing.commands import AuthorizedRunCommand
    from cnes_domain.billing.execution import RunBillingState
    from cnes_domain.billing.ports import ClockPort
    from cnes_domain.control_plane.entities import IdempotencyRecord, Run
    from cnes_domain.types import TenantId
    from cnes_infra.control_plane.dynamodb_codec import Action, Item

    type StoredRun = Callable[[TenantId, str], Run | None]

_FIXED_ACTIONS = 4
_EVENT_TYPE = "run.authorized"


@dataclass(frozen=True, slots=True)
class _Records:
    run: Run
    state: RunBillingState
    idempotency: IdempotencyRecord
    event: OutboxEvent


def _records(command: AuthorizedRunCommand, now: datetime) -> _Records:
    request, authorization = command.request, command.authorization
    run = canonical_run(request, now)
    identity = (request.tenant_id, RUN_SCOPE, request.idempotency_key)
    event = OutboxEvent(
        tenant_id=request.tenant_id,
        event_id=deterministic_id(_EVENT_TYPE, request.tenant_id, request.run_id),
        event_type=_EVENT_TYPE,
        aggregate_id=request.run_id,
        payload={
            "billing_account_id": request.billing_account_id,
            "plan_version_id": authorization.plan_version_id,
            "entitlement_version": authorization.entitlement_version,
            "dataset_name": request.dataset_name,
        },
        created_at=now,
        delivered_at=None,
    )
    return _Records(
        run=run,
        state=run_billing_state(request, authorization, now),
        idempotency=idempotency_record(identity, request.request_hash, run.run_id, now),
        event=event,
    )


def _replayed_run(
    stored: Item, identity: tuple[TenantId, str, str], stored_run: StoredRun
) -> Run:
    record = decode_idempotency_record(stored, identity)
    run = stored_run(record.tenant_id, record.resource_id)
    if run is None:
        raise PermanentBillingError("run_missing_after_replay")
    return run


class UnmeteredRuns:
    """Cria o Run autorizado fora da medição, com o companion e a idempotência do livro."""

    def __init__(self, client: Any, table_name: str, clock: ClockPort) -> None:
        self._client = client
        self._table = table_name
        self._clock = clock

    def create(self, command: AuthorizedRunCommand, stored_run: StoredRun) -> Run:
        """Returns: Run persistido (o mesmo em replays).

        Raises: IdempotencyConflict, PermanentBillingError, RetryableBillingError.
        """
        request, now = command.request, self._clock()
        identity = (request.tenant_id, RUN_SCOPE, request.idempotency_key)
        query = ReplayQuery(identity, request.request_hash, now)
        replay = read_replay(self._client, self._table, query)
        if replay.stored is not None:
            return _replayed_run(replay.stored, identity, stored_run)
        records = _records(command, now)
        actions = self._actions(records, command, replay.expired)
        if transact(self._client, actions):
            return records.run
        replay = read_replay(self._client, self._table, query)
        if replay.stored is not None:
            return _replayed_run(replay.stored, identity, stored_run)
        collisions = collision_keys(actions, idempotency_key(*identity))
        if any_present(self._client, self._table, collisions):
            raise PermanentBillingError("run_conflict")
        raise RetryableBillingError("run_creation_contended")

    def _actions(
        self, records: _Records, command: AuthorizedRunCommand, expired: Item | None
    ) -> tuple[Action, ...]:
        table = self._table
        return (
            put_new(table, run_item(records.run)),
            *run_dependency_actions(table, records.run, _FIXED_ACTIONS),
            put_new(table, encode_run_billing_state(records.state)),
            idempotency_put(table, records.idempotency, command.authorization, expired),
            put_new(table, outbox_item(records.event)),
        )
