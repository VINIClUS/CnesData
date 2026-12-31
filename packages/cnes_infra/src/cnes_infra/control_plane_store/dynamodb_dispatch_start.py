"""Claims e cancelamentos de dispatch serializados com o gate no DynamoDB."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, Final

from botocore.exceptions import ClientError

from cnes_domain.control_plane import Conflict, DispatchOutcome, DispatchState, RunDispatch
from cnes_domain.environment_gate import REFUSED_START_STATE
from cnes_infra.control_plane import (
    decode_model,
    dispatch_key,
    item_key,
    payload,
    put_action,
    transaction_conflict,
)
from cnes_infra.control_plane_store.dynamodb_environment_gate import fence_key, semaphore_key

# These helpers implement the adapter's private transaction boundary.
# ruff: noqa: SLF001
# pyright: reportPrivateUsage=false
if TYPE_CHECKING:
    from cnes_domain.control_plane import (
        CancelReservedRunDispatch,
        ClaimRunDispatchStart,
        RefuseRunDispatchStart,
    )
    from cnes_infra.control_plane_store.dynamodb_dispatch import DynamoDBDispatch

_REFUSAL_ATTEMPTS: Final = 5


def claim_start(
    adapter: DynamoDBDispatch,
    command: ClaimRunDispatchStart,
) -> RunDispatch | None:
    item = adapter._get_item(dispatch_key(command.tenant_id, command.run_id))
    if item is None:
        return None
    dispatch = decode_model(item, RunDispatch)
    if dispatch.state is DispatchState.STARTING:
        return None
    invalid = (
        dispatch.state is not DispatchState.RESERVED
        or dispatch.dispatch_id != command.dispatch_id
        or dispatch.generation != command.claim.generation
        or dispatch.lease_until <= command.now
    )
    if invalid:
        return None
    semaphore = adapter._get_item(semaphore_key(command.environment))
    if semaphore is None:
        return None
    updated = dispatch.model_copy(
        update={"state": DispatchState.STARTING, "start_claim": command.claim}
    )
    try:
        adapter._transact(
            (
                _fence_claim(adapter, command),
                _semaphore_claim(adapter, command),
                put_action(adapter._table_name, adapter._dispatch_item(updated), payload(item)),
            )
        )
    except Conflict:
        return None
    return updated


def cancel_reserved(
    adapter: DynamoDBDispatch,
    command: CancelReservedRunDispatch,
) -> RunDispatch | None:
    item = adapter._get_item(dispatch_key(command.tenant_id, command.run_id))
    if item is None:
        return None
    dispatch = decode_model(item, RunDispatch)
    if (
        dispatch.dispatch_id != command.dispatch_id
        or dispatch.state is not DispatchState.RESERVED
        or dispatch.generation != command.claim.generation
    ):
        return None
    updated = dispatch.model_copy(
        update={
            "state": DispatchState.TERMINAL,
            "terminal_outcome": DispatchOutcome.CANCELED,
            "canceled_before_send": True,
            "start_claim": command.claim,
        }
    )
    semaphore = adapter._get_item(semaphore_key(command.environment))
    if semaphore is None:
        return None
    expected = {
        "token": {"N": str(command.claim.permit_token)},
        "holder_dispatch_id": {"S": command.dispatch_id},
        "holder_tenant_id": {"S": command.tenant_id},
        "holder_run_id": {"S": command.run_id},
        "generation": {"N": str(command.claim.generation)},
        "request_sha256": {"S": command.claim.request_sha256},
        "start_state": {"S": DispatchState.RESERVED.value},
    }
    if any(semaphore.get(key) != value for key, value in expected.items()):
        return None
    check = {
        "ConditionCheck": {
            "TableName": adapter._table_name,
            "Key": item_key(*semaphore_key(command.environment)),
            "ConditionExpression": " AND ".join(f"#v{i} = :v{i}" for i in range(len(expected))),
            "ExpressionAttributeNames": {f"#v{i}": key for i, key in enumerate(expected)},
            "ExpressionAttributeValues": {
                f":v{i}": value for i, value in enumerate(expected.values())
            },
        }
    }
    try:
        adapter._transact(
            (check, put_action(adapter._table_name, adapter._dispatch_item(updated), payload(item)))
        )
    except Conflict:
        return None
    return updated


def refuse_start(adapter: DynamoDBDispatch, command: RefuseRunDispatchStart) -> bool:
    action = _semaphore_refusal(adapter, command)
    for _ in range(_REFUSAL_ATTEMPTS):
        try:
            adapter._transact((action,))
        except Conflict:
            return False
        except ClientError as error:
            if not transaction_conflict(error):
                raise
        else:
            return True
    return False


def _semaphore_refusal(
    adapter: DynamoDBDispatch, command: RefuseRunDispatchStart
) -> dict[str, Any]:
    names = {
        "#token": "token",
        "#tenant": "holder_tenant_id",
        "#run": "holder_run_id",
        "#dispatch": "holder_dispatch_id",
        "#generation": "generation",
        "#request": "request_sha256",
        "#start": "start_state",
        "#execution": "execution_ref",
        "#updated": "updated_at",
        "#period": "attempt_period",
    }
    values = {
        ":token": {"N": str(command.claim.permit_token)},
        ":tenant": {"S": command.tenant_id},
        ":run": {"S": command.run_id},
        ":dispatch": {"S": command.dispatch_id},
        ":generation": {"N": str(command.claim.generation)},
        ":request": {"S": command.claim.request_sha256},
        ":starting": {"S": DispatchState.STARTING.value},
        ":refused": {"S": REFUSED_START_STATE},
        ":updated": {"S": command.refused_at.isoformat()},
    }
    # Without the month the release refunds nothing; a stale one must never stand in for it.
    period = " REMOVE #period"
    if command.attempt_period is not None:
        period = ", #period = :period"
        values[":period"] = {"S": command.attempt_period}
    return {
        "Update": {
            "TableName": adapter._table_name,
            "Key": item_key(*semaphore_key(command.environment)),
            "UpdateExpression": f"SET #start = :refused, #updated = :updated{period}",
            "ConditionExpression": (
                "#token = :token AND #tenant = :tenant AND #run = :run "
                "AND #dispatch = :dispatch AND #generation = :generation AND #request = :request "
                "AND #start IN (:starting, :refused) AND attribute_not_exists(#execution)"
            ),
            "ExpressionAttributeNames": names,
            "ExpressionAttributeValues": values,
        }
    }


def _semaphore_claim(adapter: DynamoDBDispatch, command: ClaimRunDispatchStart) -> dict[str, Any]:
    names = {
        "#token": "token",
        "#tenant": "holder_tenant_id",
        "#run": "holder_run_id",
        "#dispatch": "holder_dispatch_id",
        "#generation": "generation",
        "#request": "request_sha256",
        "#fence": "fence_version",
        "#start": "start_state",
        "#initial": "initial_state",
        "#updated": "updated_at",
        "#canary": "canary_promotion_id",
        "#lease": "lease_until",
    }
    values = {
        ":token": {"N": str(command.claim.permit_token)},
        ":tenant": {"S": command.tenant_id},
        ":run": {"S": command.run_id},
        ":dispatch": {"S": command.dispatch_id},
        ":generation": {"N": str(command.claim.generation)},
        ":request": {"S": command.claim.request_sha256},
        ":fence": {"N": str(command.claim.fence_version)},
        ":starting": {"S": DispatchState.STARTING.value},
        ":reserved": {"S": DispatchState.RESERVED.value},
        ":updated": {"S": command.now.isoformat()},
        ":canary": {"S": command.claim.promotion_id or ""},
    }
    return {
        "Update": {
            "TableName": adapter._table_name,
            "Key": item_key(*semaphore_key(command.environment)),
            "UpdateExpression": (
                "SET #generation = :generation, #request = :request, #fence = :fence, "
                "#start = :starting, #initial = :reserved, #updated = :updated"
            ),
            "ConditionExpression": (
                "#token = :token AND #tenant = :tenant AND #run = :run "
                "AND #dispatch = :dispatch AND #lease > :updated AND "
                "(attribute_not_exists(#start) OR #start = :reserved) AND "
                "(attribute_not_exists(#generation) OR #generation = :generation) AND "
                "(attribute_not_exists(#request) OR #request = :request) AND "
                "(attribute_not_exists(#canary) OR #canary = :canary)"
            ),
            "ExpressionAttributeNames": names,
            "ExpressionAttributeValues": values,
        }
    }


def _fence_claim(adapter: DynamoDBDispatch, command: ClaimRunDispatchStart) -> dict[str, Any]:
    return {
        "ConditionCheck": {
            "TableName": adapter._table_name,
            "Key": item_key(*fence_key(command.environment)),
            "ConditionExpression": (
                "(attribute_not_exists(pk) AND :version = :zero) OR "
                "(#version = :version AND (#state = :open OR "
                "(#state = :closed AND #promotion = :promotion)))"
            ),
            "ExpressionAttributeNames": {
                "#state": "state",
                "#promotion": "promotion_id",
                "#version": "version",
            },
            "ExpressionAttributeValues": {
                ":version": {"N": str(command.claim.fence_version)},
                ":zero": {"N": "0"},
                ":open": {"S": "OPEN"},
                ":closed": {"S": "CLOSED"},
                ":promotion": {"S": command.claim.promotion_id or ""},
            },
        }
    }
