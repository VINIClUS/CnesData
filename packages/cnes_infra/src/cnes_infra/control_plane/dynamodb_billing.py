"""Operações de billing do control plane DynamoDB: run sem medição, vinculação e claim."""

from __future__ import annotations

from datetime import timedelta
from enum import Enum
from time import sleep
from typing import TYPE_CHECKING, cast

from cnes_domain.billing.errors import PermanentBillingError, RetryableBillingError
from cnes_domain.billing.execution import RunExecutionBindingCommand
from cnes_domain.billing.execution_policy import apply_execution_binding
from cnes_domain.control_plane.entities import RunDispatch
from cnes_domain.control_plane.enums import DispatchState
from cnes_domain.profiles import BillingMode
from cnes_infra.control_plane.dynamodb_billing_fences import DynamoBillingFencesMixin
from cnes_infra.control_plane.dynamodb_codec import Action, Item, decode_model

if TYPE_CHECKING:
    from datetime import datetime

    from cnes_domain.billing.commands import (
        AuthorizedRunCommand,
        ConsumeReservationCommand,
        ReleaseReservationCommand,
        ReserveRunCommand,
    )
    from cnes_domain.billing.execution import RunBillingState
    from cnes_domain.billing.models import QuotaReservation, RunAuthorization
    from cnes_domain.billing.revocation import RevocableRunPage, RevokeRunCommand
    from cnes_domain.control_plane.commands import ClaimRunUnit
    from cnes_domain.control_plane.entities import OutboxEvent, Run, RunUnit
    from cnes_domain.ports.control_plane import ControlPlanePort
    from cnes_domain.types import TenantId
    from cnes_infra.billing.dynamodb_quota_actions import StoredCompanion
    from cnes_infra.billing.dynamodb_quota_ledger import QuotaLedger
    from cnes_infra.billing.dynamodb_revocation import DynamoRevocationStore

_BIND_ATTEMPTS = 2
CLAIM_BIND_BACKOFF_SECONDS = (0.5, 1.0, 2.0)


class ClaimDeferred(Enum):
    BIND_PENDING = "bind_pending"


# billing.keys imports control_plane.dynamodb_keys: billing imports stay lazy (cycle).
class DynamoBillingMixin(DynamoBillingFencesMixin):
    def _quota(self) -> QuotaLedger:
        from cnes_infra.billing.dynamodb_quota_ledger import QuotaLedger

        return QuotaLedger(self._client, self._table_name, self._clock)

    def reserve_and_create_run(self, command: ReserveRunCommand) -> RunAuthorization:
        """Reserva quota e cria o Run e o companion atomicamente."""
        return self._quota().reserve_and_create_run(command)

    def consume_reservation(self, command: ConsumeReservationCommand) -> QuotaReservation:
        """Consome a reserva de quota do run."""
        return self._quota().consume(command)

    def release_reservation(self, command: ReleaseReservationCommand) -> QuotaReservation:
        """Libera a reserva de quota do run."""
        return self._quota().release(command)

    def create_unmetered_run(self, command: AuthorizedRunCommand) -> Run:
        """Cria Run e companion sem reserva em uma transação.

        Args: command: pedido e autorização já decididas.
        Returns: Run persistido (o mesmo em replays).
        Raises: IdempotencyConflict, PermanentBillingError, RetryableBillingError.
        """
        return self._quota().create_unmetered_run(command, self.get_run)

    def _companion(self, tenant_id: TenantId, run_id: str) -> StoredCompanion | None:
        return _stored(self._billing_item(tenant_id, run_id))

    def _billing_item(self, tenant_id: TenantId, run_id: str) -> Item | None:
        from cnes_infra.billing.dynamodb_items import get_item
        from cnes_infra.billing.keys import run_billing_key

        key = run_billing_key(tenant_id, run_id)
        return get_item(self._client, self._table_name, key, True)

    def get_run_billing_state(self, tenant_id: TenantId, run_id: str) -> RunBillingState | None:
        """Lê o companion de billing do run."""
        companion = self._companion(tenant_id, run_id)
        return None if companion is None else companion.state

    def bind_run_execution(self, command: RunExecutionBindingCommand) -> RunBillingState:
        """Vincula a execução ao companion por compare-and-set.

        Raises: PermanentBillingError, RetryableBillingError: run_execution_contended.
        """
        from cnes_infra.billing.dynamodb_items import transact

        for _ in range(_BIND_ATTEMPTS):
            companion = self._companion(command.tenant_id, command.run_id)
            state = None if companion is None else companion.state
            updated = apply_execution_binding(state, command)
            if updated is state:
                return updated
            action = cast("StoredCompanion", companion).replace(self._table_name, updated)
            if transact(self._client, (action,)):
                return updated
        raise RetryableBillingError("run_execution_contended")

    def claim_run_unit(self, command: ClaimRunUnit) -> RunUnit | None:
        """Reivindica a unidade, reintentando só enquanto o companion aguarda o bind."""
        deadline = command.now + timedelta(seconds=command.lease_seconds)
        result = self._claim_run_unit_once(command)
        for delay in CLAIM_BIND_BACKOFF_SECONDS:
            if result is not ClaimDeferred.BIND_PENDING:
                return result
            if self._clock() + timedelta(seconds=delay) >= deadline:
                return None
            sleep(delay)
            result = self._claim_run_unit_once(command.model_copy(update={"now": self._clock()}))
        return None if result is ClaimDeferred.BIND_PENDING else result

    def _claim_billing_checks(self, dispatch_item: Item) -> list[Action] | ClaimDeferred | None:
        from cnes_infra.billing.keys import run_billing_key

        dispatch = decode_model(dispatch_item, RunDispatch)
        companion = _stored(self._get_item(run_billing_key(dispatch.tenant_id, dispatch.run_id)))
        if self._billing.mode is not BillingMode.STRIPE:
            return _disabled_claim_checks(self._table_name, companion)
        if companion is None:
            return None if self._billing.enforced else []
        state = companion.state
        if state.cancel_requested:
            return None
        verdict = _binding_verdict(state, dispatch)
        if verdict is True:
            return [companion.guard(self._table_name)]
        if verdict is None and _bound_without_companion(dispatch):
            return self._repair_claim_binding(dispatch, state)
        return ClaimDeferred.BIND_PENDING if verdict is None else None

    def _repair_claim_binding(
        self, dispatch: RunDispatch, state: RunBillingState
    ) -> list[Action] | ClaimDeferred | None:
        try:
            self.bind_run_execution(_repair_command(dispatch, state, self._clock()))
        except PermanentBillingError:
            return None
        except RetryableBillingError:
            return ClaimDeferred.BIND_PENDING
        repaired = cast("StoredCompanion", self._companion(dispatch.tenant_id, dispatch.run_id))
        state = repaired.state
        if state.cancel_requested or _binding_verdict(state, dispatch) is not True:
            return None
        return [repaired.guard(self._table_name)]

    def list_revocable_runs(
        self, billing_account_id: str, limit: int, cursor: str | None
    ) -> RevocableRunPage:
        """Lista os Runs revogáveis da conta com leitura forte."""
        return self._revocation_store().list_revocable_runs(billing_account_id, limit, cursor)

    def request_run_revocation(
        self, command: RevokeRunCommand, event: OutboxEvent
    ) -> RunBillingState:
        """Cerca o Run com cancel_requested, fence+1 e evento atomicamente."""
        return self._revocation_store().request_run_revocation(command, event)

    def _revocation_store(self) -> DynamoRevocationStore:
        from cnes_infra.billing.dynamodb_revocation import DynamoRevocationStore

        plane = cast("ControlPlanePort", self)
        return DynamoRevocationStore(self._client, self._table_name, plane, self._clock)


def _stored(item: Item | None) -> StoredCompanion | None:
    from cnes_infra.billing.dynamodb_quota_actions import stored_companion

    return None if item is None else stored_companion(item)


def _disabled_claim_checks(
    table_name: str, companion: StoredCompanion | None
) -> list[Action] | None:
    if companion is None:
        return []
    if companion.state.cancel_requested:
        return None
    return [companion.guard(table_name)]


def _bound_without_companion(dispatch: RunDispatch) -> bool:
    return dispatch.state is DispatchState.STARTED and dispatch.execution_ref is not None


def _repair_command(
    dispatch: RunDispatch, state: RunBillingState, now: datetime
) -> RunExecutionBindingCommand:
    first = state.execution_generation == 0
    return RunExecutionBindingCommand(
        tenant_id=dispatch.tenant_id,
        run_id=dispatch.run_id,
        wave_id=dispatch.wave_id,
        dispatch_id=dispatch.dispatch_id,
        generation=dispatch.generation,
        execution_ref=cast("str", dispatch.execution_ref),
        unit_ids=dispatch.unit_ids,
        expected_previous_dispatch_id=None if first else state.execution_dispatch_id,
        expected_previous_execution_ref=None if first else state.execution_ref,
        expected_entitlement_version=state.authorization.entitlement_version,
        expected_fencing_token=state.fencing_token,
        bound_at=now,
    )


def _binding_verdict(state: RunBillingState, dispatch: RunDispatch) -> bool | None:
    unbound = state.execution_ref is None or dispatch.execution_ref is None
    if unbound or state.execution_dispatch_id != dispatch.dispatch_id:
        return None
    return state.execution_ref == dispatch.execution_ref
