"""Fence de promoção e semáforo de unidade do ambiente no DynamoDB do control plane."""

from __future__ import annotations

import logging
import re
from datetime import datetime
from typing import TYPE_CHECKING, Final, cast

from botocore.exceptions import ClientError

from cnes_domain.control_plane import Conflict
from cnes_domain.control_plane import ControlPlaneErrorCode as ErrorCode
from cnes_domain.environment_gate import (
    AcquisitionStatus,
    EnvironmentGateState,
    FenceState,
    PermitAcquisition,
    PermitHolder,
    PromotionFence,
    UnitPermit,
    close_fence,
    decide_acquisition,
    reopen_fence,
    require_environment,
)
from cnes_infra.control_plane import item_key, timestamp, transaction_conflict
from cnes_infra.control_plane_store.dynamodb_gate_updates import (
    HELD_CONDITION,
    HOLDER_DISPATCH,
    UNBOUND_CONDITION,
    GateUpdate,
    gate_names,
    number_value,
    refund_request,
    release_update,
    text_value,
)
from cnes_infra.control_plane_store.dynamodb_host import DynamoDBHost
from cnes_infra.control_plane_store.dynamodb_promotion_snapshot import (
    close_transaction,
    decode_fence,
)

if TYPE_CHECKING:
    from collections.abc import Callable

    from cnes_domain.environment_gate import (
        AcquireUnitPermit,
        AttemptRefund,
        BindUnitPermit,
        ClosePromotionFence,
        ReanchorUnitPermit,
        ReleaseUnitPermit,
        RenewUnitPermit,
        ReopenPromotionFence,
    )
    from cnes_infra.control_plane import Action, Item

logger = logging.getLogger(__name__)
OUTBOX_CURSOR_KEY: Final = ("OUTBOX#CURSOR", "CURSOR")
_PERIOD = re.compile(r"^[0-9]{4}-(0[1-9]|1[0-2])$")
_ATTEMPTS = 3
_FENCE_ENTITY = "PROMOTIONFENCE"
_SEMAPHORE_ENTITY = "UNITSEMAPHORE"


def fence_key(environment: str) -> tuple[str, str]:
    """Chave do fence de promoção, em partição própria do ambiente.

    Raises: ValueError: Ambiente fora de `^[a-z][a-z0-9-]{0,31}$`.
    """
    return f"ENV#{require_environment(environment)}#FENCE", "FENCE"


def semaphore_key(environment: str) -> tuple[str, str]:
    """Chave do semáforo de unidade, em partição própria do ambiente.

    Raises: ValueError: Ambiente fora de `^[a-z][a-z0-9-]{0,31}$`.
    """
    return f"ENV#{require_environment(environment)}#SEMAPHORE", "UNIT"


def attempts_key(environment: str, period: str) -> tuple[str, str]:
    """Chave do contador mensal de tentativas de start do ambiente.

    Args: environment: Nome do ambiente; period: Mês UTC `YYYY-MM`.
    Raises: ValueError: Ambiente ou período inválido.
    """
    partition = f"ENV#{require_environment(environment)}#ATTEMPTS"
    if not _PERIOD.fullmatch(period):
        raise ValueError("reason=invalid_period field=period")
    return partition, f"MONTH#{period}"


def _optional_text(item: Item, name: str) -> str | None:
    return item[name]["S"] if name in item else None


def _decode_permit(item: Item | None, environment: str) -> UnitPermit | None:
    if item is None or HOLDER_DISPATCH not in item:
        return None
    holder = PermitHolder(
        item["holder_tenant_id"]["S"],
        item["holder_run_id"]["S"],
        item[HOLDER_DISPATCH]["S"],
    )
    return UnitPermit(
        environment=environment,
        token=int(item["token"]["N"]),
        holder=holder,
        execution_ref=_optional_text(item, "execution_ref"),
        acquired_at=datetime.fromisoformat(item["acquired_at"]["S"]),
        lease_until=datetime.fromisoformat(item["lease_until"]["S"]),
        canary_promotion_id=_optional_text(item, "canary_promotion_id"),
        generation=int(item["generation"]["N"]) if "generation" in item else None,
        request_sha256=_optional_text(item, "request_sha256"),
        start_state=_optional_text(item, "start_state"),
        fence_version=int(item["fence_version"]["N"]) if "fence_version" in item else None,
        observed_at=(
            datetime.fromisoformat(item["observed_at"]["S"]) if "observed_at" in item else None
        ),
        send_disabled_at=(
            datetime.fromisoformat(item["send_disabled_at"]["S"])
            if "send_disabled_at" in item
            else None
        ),
        resolution=_optional_text(item, "resolution"),
        proof_sha256=_optional_text(item, "proof_sha256"),
        attempt_period=_optional_text(item, "attempt_period"),
    )


def _fence_check(table_name: str, command: AcquireUnitPermit) -> Action:
    condition = "attribute_not_exists(pk) OR #state = :open"
    values = {":open": text_value(FenceState.OPEN.value)}
    if command.canary_promotion_id is not None:
        condition += " OR #promotion = :canary"
        values[":canary"] = text_value(command.canary_promotion_id)
    return {
        "ConditionCheck": {
            "TableName": table_name,
            "Key": item_key(*fence_key(command.environment)),
            "ConditionExpression": condition,
            "ExpressionAttributeNames": gate_names(condition),
            "ExpressionAttributeValues": values,
        }
    }


def _claim(table_name: str, command: AcquireUnitPermit) -> Action:
    holder = command.holder
    sets = [
        "#entity = :entity",
        "#holder_tenant = :tenant",
        "#holder_run = :run",
        "#holder_dispatch = :dispatch",
        "#acquired = :now",
        "#lease = :lease",
        "#updated = :now",
    ]
    values = {
        ":entity": text_value(_SEMAPHORE_ENTITY),
        ":tenant": text_value(holder.tenant_id),
        ":run": text_value(holder.run_id),
        ":dispatch": text_value(holder.dispatch_id),
        ":now": text_value(timestamp(command.now)),
        ":lease": text_value(timestamp(command.lease_until)),
        ":one": number_value(1),
    }
    if command.canary_promotion_id is not None:
        sets.append("#canary = :canary")
        values[":canary"] = text_value(command.canary_promotion_id)
    if holder.generation is not None and holder.request_sha256 is not None:
        sets.extend(["#generation = :generation", "#request = :request", "#start = :reserved"])
        values.update(
            {
                ":generation": number_value(holder.generation),
                ":request": text_value(holder.request_sha256),
                ":reserved": text_value("RESERVED"),
            }
        )
    update = GateUpdate(
        f"SET {', '.join(sets)} ADD #token :one",
        "attribute_not_exists(#holder_dispatch)",
        values,
    )
    key = item_key(*semaphore_key(command.environment))
    return {"Update": {"TableName": table_name, "Key": key, **update.request()}}


def _bind(command: BindUnitPermit) -> GateUpdate:
    bound = "(attribute_not_exists(#execution_ref) OR #execution_ref = :ref)"
    return GateUpdate(
        "SET #execution_ref = :ref, #updated = :now, #start = :started",
        f"{HELD_CONDITION} AND {bound}",
        {
            ":token": number_value(command.token),
            ":ref": text_value(command.execution_ref),
            ":started": text_value("STARTED"),
            ":now": text_value(timestamp(command.now)),
        },
    )


def _renew(command: RenewUnitPermit) -> GateUpdate:
    return GateUpdate(
        "SET #lease = :lease, #updated = :now",
        HELD_CONDITION,
        {
            ":token": number_value(command.token),
            ":lease": text_value(timestamp(command.lease_until)),
            ":now": text_value(timestamp(command.now)),
        },
    )


def _reanchor(command: ReanchorUnitPermit) -> GateUpdate:
    # The anchor only advances: a stale clock must never shorten the absence grace.
    return GateUpdate(
        "SET #acquired = :now, #updated = :now",
        f"{HELD_CONDITION} AND {UNBOUND_CONDITION} AND #acquired <= :now "
        "AND (attribute_not_exists(#start) OR #start = :reserved)",
        {
            ":token": number_value(command.token),
            ":now": text_value(timestamp(command.now)),
            ":reserved": text_value("RESERVED"),
        },
    )


def _fence_write(current: PromotionFence, updated: PromotionFence) -> GateUpdate:
    values = {
        ":entity": text_value(_FENCE_ENTITY),
        ":state": text_value(updated.state.value),
        ":promotion": text_value(cast("str", updated.promotion_id)),
        ":version": number_value(updated.version),
        ":changed": text_value(timestamp(cast("datetime", updated.changed_at))),
    }
    condition = "attribute_not_exists(pk)"
    if current.version:
        condition = "#version = :expected"
        values[":expected"] = number_value(current.version)
    expression = (
        "SET #entity = :entity, #state = :state, #promotion = :promotion, "
        "#version = :version, #changed = :changed"
    )
    return GateUpdate(expression, condition, values)


def _acquisition(
    state: EnvironmentGateState,
    command: AcquireUnitPermit,
    committed: bool,
) -> PermitAcquisition | None:
    permit = state.permit
    if committed and permit is not None and permit.holder == command.holder:
        return PermitAcquisition(AcquisitionStatus.ACQUIRED, permit)
    status = decide_acquisition(state, command)
    if status is AcquisitionStatus.ACQUIRED:
        return None
    return PermitAcquisition(status, permit)


class DynamoDBEnvironmentGate(DynamoDBHost):
    """Fence e semáforo do ambiente em itens próprios: sem Scan, sem TTL, nunca apagados."""

    def observe_environment_gate(self, environment: str) -> EnvironmentGateState:
        """Lê fence e semáforo com leitura fortemente consistente; fence ausente é aberto.

        Raises: ValueError: Ambiente inválido.
        """
        fence = decode_fence(self._get_item(fence_key(environment)), environment)
        semaphore = self._get_item(semaphore_key(environment))
        permit = _decode_permit(semaphore, environment)
        return EnvironmentGateState(
            environment,
            fence,
            permit,
            fence.closed_membership,
            fence.closed_membership_sha256,
            semaphore["settlement"]["S"].encode()
            if semaphore and "settlement" in semaphore
            else None,
        )

    def acquire_unit_permit(self, command: AcquireUnitPermit) -> PermitAcquisition:
        """Adquire o semáforo numa transação que exige o fence admissível.

        Returns: ACQUIRED/REENTERED com o permit do dispatch; FENCE_CLOSED/HELD com o atual.
        Raises: Conflict: Conflito transacional persistente.
        """
        for _ in range(_ATTEMPTS):
            committed = self._gate_claim(command)
            state = self.observe_environment_gate(command.environment)
            outcome = _acquisition(state, command, committed)
            if outcome is not None:
                return outcome
        raise Conflict(ErrorCode.TRANSACTION_CONFLICT)

    def bind_unit_permit(self, command: BindUnitPermit) -> bool:
        """Vincula a execução ao permit do token; False com token ou vínculo divergente."""
        return self._gate_semaphore(command.environment, _bind(command))

    def renew_unit_permit(self, command: RenewUnitPermit) -> bool:
        """Renova o lease do permit do token; False com token divergente."""
        return self._gate_semaphore(command.environment, _renew(command))

    def release_unit_permit(self, command: ReleaseUnitPermit) -> bool:
        """Remove o detentor sem apagar o item; False com token divergente ou já liberado.

        Com anchor, False também se o permit foi vinculado ou reancorado depois da prova. Com
        refund, a mesma transação devolve a tentativa; sem ela no mês ou negada no IAM, só libera.
        """
        update = release_update(command)
        if command.refund is not None and self._release_refunding(command, update):
            return True
        return self._gate_semaphore(command.environment, update)

    def reanchor_unit_permit(self, command: ReanchorUnitPermit) -> bool:
        """Reancora a carência do permit do token; False com token divergente, bind ou recuo."""
        return self._gate_semaphore(command.environment, _reanchor(command))

    def close_promotion_fence(self, command: ClosePromotionFence) -> bool:
        """Close FENCE while atomically checking the exact semaphore snapshot."""
        for _ in range(_ATTEMPTS):
            fence_item = self._get_item(fence_key(command.environment))
            semaphore_item = self._get_item(semaphore_key(command.environment))
            current = decode_fence(fence_item, command.environment)
            updated = close_fence(current, command)
            if updated is None:
                return False
            if current.state is FenceState.CLOSED:
                return bool(current.closed_membership_sha256)
            permit = _decode_permit(semaphore_item, command.environment)
            try:
                self._transact(
                    close_transaction(
                        self._table_name,
                        current,
                        updated,
                        (permit, semaphore_item),
                    )
                )
            except (Conflict, ClientError) as error:
                if isinstance(error, ClientError) and not transaction_conflict(error):
                    raise
                continue
            return True
        raise Conflict(ErrorCode.TRANSACTION_CONFLICT)

    def close_promotion_fence_snapshot(self, command: ClosePromotionFence) -> EnvironmentGateState:
        """Close and return the strongly-read persisted membership snapshot."""
        if not self.close_promotion_fence(command):
            raise Conflict(ErrorCode.TRANSACTION_CONFLICT)
        return self.observe_environment_gate(command.environment)

    def confirm_promotion_close(
        self, environment: str, promotion_id: str, observed_at: datetime
    ) -> EnvironmentGateState:
        state = self.observe_environment_gate(environment)
        fence = state.fence
        if fence.state is not FenceState.CLOSED or fence.promotion_id != promotion_id:
            raise Conflict(ErrorCode.TRANSACTION_CONFLICT)
        if fence.confirmed_at is not None:
            return state
        update = GateUpdate(
            "SET #confirmed = :confirmed",
            "#version = :version AND #state = :closed AND attribute_not_exists(#confirmed)",
            {
                ":confirmed": text_value(timestamp(observed_at)),
                ":version": number_value(fence.version),
                ":closed": text_value("CLOSED"),
            },
        )
        self._gate_write(fence_key(environment), update)
        confirmed = self.observe_environment_gate(environment)
        if confirmed.fence.confirmed_at is None or confirmed.fence.version != fence.version:
            raise Conflict(ErrorCode.TRANSACTION_CONFLICT)
        return confirmed

    def reopen_promotion_fence(self, command: ReopenPromotionFence) -> bool:
        """Reabre o fence por CAS de versão; False sem a promoção correspondente."""
        return self._gate_fence(command.environment, lambda fence: reopen_fence(fence, command))

    def _release_refunding(self, command: ReleaseUnitPermit, update: GateUpdate) -> bool:
        refund = cast("AttemptRefund", command.refund)
        semaphore = item_key(*semaphore_key(command.environment))
        month = item_key(*attempts_key(command.environment, refund.period))
        released: Action = {
            "Update": {"TableName": self._table_name, "Key": semaphore, **update.request()}
        }
        returned: Action = {
            "Update": {
                "TableName": self._table_name,
                "Key": month,
                **refund_request(refund.dispatch_id, command.token),
            }
        }
        try:
            applied = self._gate_transact((released, returned))
        except ClientError as error:
            if error.response.get("Error", {}).get("Code") != "AccessDeniedException":
                raise
            logger.warning(
                "execution_attempt_refund_denied environment=%s dispatch_id=%s period=%s",
                command.environment,
                refund.dispatch_id,
                refund.period,
            )
            return False
        logger.info(
            "execution_attempt_refunded environment=%s dispatch_id=%s period=%s applied=%s",
            command.environment,
            refund.dispatch_id,
            refund.period,
            applied,
        )
        return applied

    def _gate_transact(self, actions: tuple[Action, ...]) -> bool:
        for _ in range(_ATTEMPTS):
            try:
                self._transact(actions)
            except Conflict:
                return False
            except ClientError as error:
                if not transaction_conflict(error):
                    raise
            else:
                return True
        raise Conflict(ErrorCode.TRANSACTION_CONFLICT)

    def _gate_claim(self, command: AcquireUnitPermit) -> bool:
        actions = (_fence_check(self._table_name, command), _claim(self._table_name, command))
        try:
            self._transact(actions)
        except Conflict:
            return False
        except ClientError as error:
            if not transaction_conflict(error):
                raise
            return False
        return True

    def _gate_semaphore(self, environment: str, update: GateUpdate) -> bool:
        key = semaphore_key(environment)
        for _ in range(_ATTEMPTS):
            applied = self._gate_write(key, update)
            if applied is not None:
                return applied
        raise Conflict(ErrorCode.TRANSACTION_CONFLICT)

    def _gate_fence(
        self,
        environment: str,
        change: Callable[[PromotionFence], PromotionFence | None],
    ) -> bool:
        key = fence_key(environment)
        for _ in range(_ATTEMPTS):
            current = decode_fence(self._get_item(key), environment)
            updated = change(current)
            if updated is None:
                return False
            if updated == current or self._gate_write(key, _fence_write(current, updated)):
                return True
        raise Conflict(ErrorCode.TRANSACTION_CONFLICT)

    def _gate_write(self, key: tuple[str, str], update: GateUpdate) -> bool | None:
        try:
            self._client.update_item(
                TableName=self._table_name,
                Key=item_key(*key),
                **update.request(),
            )
        except ClientError as error:
            code = error.response.get("Error", {}).get("Code")
            if code == "TransactionConflictException":
                return None
            if code != "ConditionalCheckFailedException":
                raise
            return False
        return True
