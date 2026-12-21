"""Registro condicional de agentes Edge nos backends raw."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import timedelta
from hashlib import sha256
from typing import TYPE_CHECKING

from botocore.exceptions import ClientError

from cnes_domain.control_plane.entities import Agent, IdempotencyRecord
from cnes_domain.control_plane.enums import AgentState
from cnes_domain.control_plane.errors import Conflict
from cnes_domain.control_plane.errors import ControlPlaneErrorCode as ErrorCode
from cnes_infra.control_plane.dynamodb_codec import (
    Item,
    decode_model,
    encode_model,
    payload,
    put_action,
)
from cnes_infra.control_plane.dynamodb_keys import entity_key, idempotency_key

if TYPE_CHECKING:
    from collections.abc import Callable
    from datetime import datetime

    from cnes_domain.types import TenantId
    from cnes_infra.billing.settings import BillingSettings
    from cnes_infra.control_plane.dynamodb_codec import Action

EDGE_AGENT_SCOPE = "edge_agent.register"
RESERVATION_EXPIRED = "capacity_reservation_expired"
_IDEMPOTENCY_TTL = timedelta(days=1)


def _transaction_conflict(error: ClientError) -> bool:
    reasons = error.response.get("CancellationReasons") or ()
    return any(reason.get("Code") == "TransactionConflict" for reason in reasons)


@dataclass(frozen=True, slots=True)
class EntitlementFence:
    billing_account_id: str
    entitlement_version: int


@dataclass(frozen=True, slots=True)
class NewEdgeAgent:
    tenant_id: TenantId
    agent_id: str
    fingerprint: str
    now: datetime
    reservation_id: str
    fence: EntitlementFence | None = None


@dataclass(frozen=True, slots=True)
class EdgeAgentCreation:
    agent: Agent
    created: bool


def _creation_record(command: NewEdgeAgent) -> IdempotencyRecord:
    digest = sha256(f"{command.tenant_id}\x1f{command.agent_id}".encode()).hexdigest()
    return IdempotencyRecord(
        tenant_id=command.tenant_id,
        scope=EDGE_AGENT_SCOPE,
        key=command.reservation_id,
        request_hash=digest,
        status="COMPLETED",
        resource_id=command.agent_id,
        created_at=command.now,
        expires_at=command.now + _IDEMPOTENCY_TTL,
    )


def _new_agent(command: NewEdgeAgent) -> Agent:
    return edge_agent(None, command.tenant_id, command.agent_id, command.fingerprint, command.now)


def edge_agent(  # noqa: PLR0913
    current: Agent | None, tenant_id: TenantId, agent_id: str, fingerprint: str, now: datetime
) -> Agent:
    if current is not None and current.state is AgentState.REVOKED:
        raise Conflict(ErrorCode.AGENT_REVOKED)
    if current is not None:
        return current.model_copy(
            update={
                "certificate_fingerprint": fingerprint,
                "last_seen_at": now,
            }
        )
    return Agent(
        tenant_id=tenant_id,
        agent_id=agent_id,
        state=AgentState.ACTIVE,
        version="unknown",
        certificate_fingerprint=fingerprint,
        last_seen_at=now,
        created_at=now,
    )


class DynamoEdgeRegistrationMixin:
    if TYPE_CHECKING:
        _table_name: str
        _clock: Callable[[], datetime]
        _billing: BillingSettings

        def _get_item(self, key: tuple[str, str], /) -> Item | None: ...
        def _transact(self, actions: tuple[Action, ...], /) -> None: ...

    def register_edge_agent(
        self, tenant_id: TenantId, agent_id: str, fingerprint: str, now: datetime
    ) -> Agent:
        key = entity_key(tenant_id, "AGENT", agent_id)
        for _ in range(3):
            current_item = self._get_item(key)
            current = decode_model(current_item, Agent) if current_item else None
            agent = edge_agent(current, tenant_id, agent_id, fingerprint, now)
            counted = () if current_item else self._unmetered_agent_actions(tenant_id)
            put = put_action(
                self._table_name,
                encode_model(agent, "AGENT", key),
                payload(current_item) if current_item else None,
            )
            if self._write_agent((put, *counted)):
                return agent
        raise Conflict(ErrorCode.TRANSACTION_CONFLICT)

    def _write_agent(self, actions: tuple[Action, ...]) -> bool:
        try:
            self._transact(actions)
        except Conflict:
            return False
        except ClientError as error:
            if not _transaction_conflict(error):
                raise
            return False
        return True

    def _unmetered_agent_actions(self, tenant_id: TenantId) -> tuple[Action, ...]:
        from cnes_domain.billing.models import CapacityKind
        from cnes_domain.profiles import BillingMode
        from cnes_infra.billing.dynamodb_items import decode_tenant_account
        from cnes_infra.billing.dynamodb_quota_counters import (
            capacity_seeded,
            linked_agent_actions,
            log_not_seeded,
            unlinked_agent_actions,
        )
        from cnes_infra.billing.keys import capacity_usage_key, tenant_account_key

        if self._billing.mode is not BillingMode.STRIPE or self._billing.enforced:
            return ()
        link = self._get_item(tenant_account_key(tenant_id))
        if link is None:
            return unlinked_agent_actions(self._table_name, tenant_id)
        account = decode_tenant_account(link, tenant_id)
        if not capacity_seeded(self._get_item(capacity_usage_key(account))):
            log_not_seeded(account, CapacityKind.AGENT.value)
            return ()
        return linked_agent_actions(self._table_name, account, link)

    def create_edge_agent(self, command: NewEdgeAgent) -> EdgeAgentCreation:
        """Cria o agente novo e o registro de idempotência da reserva.

        Args: command: Agente novo e reserva de capacidade que o originou.
        Returns: Agente gravado; created indica se esta reserva o criou.
        Raises: Conflict: Cancelamento condicional sem agente presente.
        """
        agent = _new_agent(command)
        key = entity_key(command.tenant_id, "AGENT", command.agent_id)
        actions = (
            put_action(self._table_name, encode_model(agent, "AGENT", key), None),
            put_action(self._table_name, self._creation_item(command), None),
        )
        try:
            self._transact((*actions, *self._fence_actions(command)))
        except Conflict:
            return self._existing_creation(command, key)
        return EdgeAgentCreation(agent=agent, created=True)

    def _fence_actions(self, command: NewEdgeAgent) -> list[Action]:
        from cnes_infra.billing.dynamodb_quota_actions import entitlement_guard

        fence = command.fence
        if fence is None:
            return []
        now = self._clock()
        consumed = self._claimed_reservation(command, fence, now)
        account, version = fence.billing_account_id, fence.entitlement_version
        return [entitlement_guard(self._table_name, account, version, now), *consumed]

    def _claimed_reservation(
        self, command: NewEdgeAgent, fence: EntitlementFence, now: datetime
    ) -> tuple[Action, ...]:
        from cnes_domain.billing.errors import RetryableBillingError
        from cnes_domain.billing.models import CapacityKind
        from cnes_infra.billing.dynamodb_quota_actions import (
            CapacityClaim,
            claim_capacity_actions,
        )
        from cnes_infra.billing.keys import capacity_reservation_key

        account = fence.billing_account_id
        item = self._get_item(capacity_reservation_key(account, command.reservation_id))
        claim = CapacityClaim(CapacityKind.AGENT, account, command.agent_id, command.tenant_id)
        consumed = claim_capacity_actions(self._table_name, item, claim, now)
        if consumed is None:
            raise RetryableBillingError(RESERVATION_EXPIRED)
        return consumed

    def _creation_item(self, command: NewEdgeAgent) -> Item:
        record = _creation_record(command)
        key = idempotency_key(record.tenant_id, record.scope, record.key)
        # No TTL attribute: capacity recovery reads this marker as durable ownership proof.
        return encode_model(record, "IDEMPOTENCYRECORD", key)

    def _existing_creation(self, command: NewEdgeAgent, key: tuple[str, str]) -> EdgeAgentCreation:
        stored = self._get_item(key)
        if stored is None:
            self._raise_fence_failure(command)
            raise Conflict(ErrorCode.TRANSACTION_CONFLICT)
        marker = self._get_item(
            idempotency_key(command.tenant_id, EDGE_AGENT_SCOPE, command.reservation_id)
        )
        created = (
            marker is not None
            and decode_model(marker, IdempotencyRecord).resource_id == command.agent_id
        )
        return EdgeAgentCreation(agent=decode_model(stored, Agent), created=created)

    def _raise_fence_failure(self, command: NewEdgeAgent) -> None:
        from cnes_domain.billing.errors import EntitlementDenied
        from cnes_infra.billing.dynamodb_items import decode_snapshot
        from cnes_infra.billing.keys import entitlement_snapshot_key

        fence = command.fence
        if fence is None:
            return
        account = fence.billing_account_id
        item = self._get_item(entitlement_snapshot_key(account))
        snapshot = None if item is None else decode_snapshot(item, account)
        if snapshot is None or (
            snapshot.entitlement_version != fence.entitlement_version
            or snapshot.valid_until <= self._clock()
        ):
            raise EntitlementDenied("reason=snapshot_changed")
        self._claimed_reservation(command, fence, self._clock())
