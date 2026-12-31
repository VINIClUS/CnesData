"""Adapters DynamoDB do contrato do gate sob moto: o de produção e o das requests do frame."""

from __future__ import annotations

from collections import Counter
from typing import TYPE_CHECKING, Any

from botocore.exceptions import ClientError

from cnes_domain.environment_gate.gate import (
    AcquisitionStatus,
    PermitAcquisition,
    decide_acquisition,
)
from cnes_domain.kernel.types import TenantId
from cnes_infra.aws.mode_canary_dispatch import (
    FIRST_GENERATION,
    StartPermit,
    UnitDispatch,
    UnitStart,
    acquire_request,
    confirm_requests,
    start_request_sha256,
)
from cnes_infra.control_plane.dynamodb_keys import item_key, timestamp
from cnes_infra.control_plane_store.dynamodb_adapter import DynamoDBControlPlane
from cnes_infra.control_plane_store.dynamodb_environment_gate import semaphore_key

if TYPE_CHECKING:
    from datetime import datetime

    from cnes_domain.environment_gate.execution_quota import AttemptOutcome, ConsumeExecutionAttempt
    from cnes_domain.environment_gate.gate import (
        AcquireUnitPermit,
        BindUnitPermit,
        ClosePromotionFence,
        EnvironmentGateState,
        PermitHolder,
        ReanchorUnitPermit,
        ReleaseUnitPermit,
        RenewUnitPermit,
        ReopenPromotionFence,
        UnitPermit,
    )

FRAME_ENVIRONMENT = "prod"
_UNIT_IDS = ("unit-01",)
# confirm_requests reads only the clock, the lease and the token: any dispatch builds them.
_CONFIRM_DISPATCH = UnitDispatch(TenantId("354130"), "run-00", "0" * 16, "0" * 16, _UNIT_IDS, 1)


def semaphore_item(permit: UnitPermit) -> dict[str, Any]:
    """Item do semáforo no formato do adapter, para semear o estado do claim de start."""
    holder = permit.holder
    texts = {
        "entity": "UNITSEMAPHORE",
        "holder_tenant_id": holder.tenant_id,
        "holder_run_id": holder.run_id,
        "holder_dispatch_id": holder.dispatch_id,
        "acquired_at": timestamp(permit.acquired_at),
        "lease_until": timestamp(permit.lease_until),
        "execution_ref": permit.execution_ref,
        "canary_promotion_id": permit.canary_promotion_id,
        "request_sha256": permit.request_sha256,
        "start_state": permit.start_state,
        "attempt_period": permit.attempt_period,
    }
    numbers = {
        "token": permit.token,
        "generation": permit.generation,
        "fence_version": permit.fence_version,
    }
    item: dict[str, Any] = item_key(*semaphore_key(permit.environment))
    item |= {name: {"S": value} for name, value in texts.items() if value is not None}
    item |= {name: {"N": str(value)} for name, value in numbers.items() if value is not None}
    return item


def frame_dispatch(holder: PermitHolder) -> UnitDispatch:
    """Dispatch do frame com a identidade do holder: wave e dispatch_id iguais, uma unidade."""
    return UnitDispatch(
        holder.tenant_id, holder.run_id, holder.dispatch_id, holder.dispatch_id, _UNIT_IDS, 1
    )


def _expressible(command: AcquireUnitPermit) -> bool:
    holder = command.holder
    return (
        command.environment == FRAME_ENVIRONMENT
        and command.canary_promotion_id is not None
        and holder.generation == FIRST_GENERATION
        and holder.request_sha256 == start_request_sha256(frame_dispatch(holder))
    )


def _confirm_start(table: str, now: datetime, lease_seconds: int) -> UnitStart:
    return UnitStart(_CONFIRM_DISPATCH, table, now, lease_seconds, "promotion")


class FrameEnvironmentGate:
    """Gate cujo acquire nativo do canary, bind e renew são as requests do product frame.

    O resto da porta, que o frame não codifica, delega ao adapter de produção.
    """

    def __init__(self, client: Any, table: str, now: datetime) -> None:
        self._client = client
        self._table = table
        self._plane = DynamoDBControlPlane(client, table, lambda: now)
        self.routed: Counter[str] = Counter()

    def observe_environment_gate(self, environment: str) -> EnvironmentGateState:
        return self._plane.observe_environment_gate(environment)

    def acquire_unit_permit(self, command: AcquireUnitPermit) -> PermitAcquisition:
        if not _expressible(command):
            return self._plane.acquire_unit_permit(command)
        self.routed["acquire"] += 1
        start = UnitStart(
            frame_dispatch(command.holder),
            self._table,
            command.now,
            command.lease_seconds,
            str(command.canary_promotion_id),
        )
        committed = self._transact(acquire_request(start))
        state = self.observe_environment_gate(command.environment)
        permit = state.permit
        if committed and permit is not None and permit.holder == command.holder:
            return PermitAcquisition(AcquisitionStatus.ACQUIRED, permit)
        status = decide_acquisition(state, command)
        assert status is not AcquisitionStatus.ACQUIRED, "frame_acquire_refused_free_semaphore"
        return PermitAcquisition(status, permit)

    def bind_unit_permit(self, command: BindUnitPermit) -> bool:
        if command.environment != FRAME_ENVIRONMENT:
            return self._plane.bind_unit_permit(command)
        self.routed["bind"] += 1
        start = _confirm_start(self._table, command.now, 1)
        bind, _ = confirm_requests(start, StartPermit(command.token, 0), command.execution_ref)
        return self._update(bind)

    def renew_unit_permit(self, command: RenewUnitPermit) -> bool:
        if command.environment != FRAME_ENVIRONMENT:
            return self._plane.renew_unit_permit(command)
        self.routed["renew"] += 1
        start = _confirm_start(self._table, command.now, command.lease_seconds)
        _, renew = confirm_requests(start, StartPermit(command.token, 0), "renew")
        return self._update(renew)

    def reanchor_unit_permit(self, command: ReanchorUnitPermit) -> bool:
        return self._plane.reanchor_unit_permit(command)

    def release_unit_permit(self, command: ReleaseUnitPermit) -> bool:
        return self._plane.release_unit_permit(command)

    def close_promotion_fence(self, command: ClosePromotionFence) -> bool:
        return self._plane.close_promotion_fence(command)

    def reopen_promotion_fence(self, command: ReopenPromotionFence) -> bool:
        return self._plane.reopen_promotion_fence(command)

    def consume_execution_attempt(self, command: ConsumeExecutionAttempt) -> AttemptOutcome:
        return self._plane.consume_execution_attempt(command)

    def _transact(self, request: dict[str, Any]) -> bool:
        try:
            self._client.transact_write_items(**request)
        except ClientError as error:
            if error.response.get("Error", {}).get("Code") != "TransactionCanceledException":
                raise
            return False
        return True

    def _update(self, request: dict[str, Any]) -> bool:
        try:
            self._client.update_item(**request)
        except ClientError as error:
            if error.response.get("Error", {}).get("Code") != "ConditionalCheckFailedException":
                raise
            return False
        return True
