"""Regras de lease e fence e a montagem das ações DynamoDB dos claims."""

from __future__ import annotations

from hashlib import sha256
from json import dumps
from typing import TYPE_CHECKING, Any

from cnes_domain.control_plane.entities import Job, RawResyncState
from cnes_domain.control_plane.enums import DispatchState, JobState, RunUnitState
from cnes_domain.control_plane.errors import Conflict, FenceRejected, LeaseLost
from cnes_domain.control_plane.errors import ControlPlaneErrorCode as ErrorCode
from cnes_infra.control_plane.dynamodb_codec import (
    absent_check_action,
    check_action,
    decode_model,
    encode_model,
    payload,
    put_action,
)
from cnes_infra.control_plane.dynamodb_keys import (
    entity_key,
    key_component,
    raw_partition,
    raw_resync_key,
    timestamp,
    unit_key,
)

if TYPE_CHECKING:
    from datetime import datetime

    from cnes_domain.control_plane.commands import (
        CommitRunUnit,
        CompleteJob,
        FailJob,
        FailRunUnit,
    )
    from cnes_domain.control_plane.entities import (
        OutboxEvent,
        RawManifestRecord,
        Run,
        RunDispatch,
        RunUnit,
    )
    from cnes_infra.control_plane.dynamodb_claims import ClaimStore
    from cnes_infra.control_plane.dynamodb_codec import Action, Item

_CLAIMABLE_JOBS = {JobState.PENDING, JobState.FAILED_RETRYABLE}
_CLAIMABLE_UNITS = {RunUnitState.PENDING, RunUnitState.FAILED_RETRYABLE}
_INDEXED_JOBS = {JobState.PENDING, JobState.LEASED, JobState.FAILED_RETRYABLE}
_LIVE_DISPATCH = {DispatchState.RESERVED, DispatchState.STARTING, DispatchState.STARTED}


def job_is_claimable(job: Job, now: datetime) -> bool:
    """Returns: True para job pendente, retentável ou com lease vencido."""
    if job.state in _CLAIMABLE_JOBS:
        return True
    return job.state is JobState.LEASED and job.lease_until is not None and job.lease_until <= now


def unit_is_claimable(unit: RunUnit, now: datetime) -> bool:
    """Returns: True para unidade pendente, retentável ou com lease vencido."""
    return unit.state in _CLAIMABLE_UNITS or (
        unit.state is RunUnitState.LEASED
        and unit.lease_until is not None
        and unit.lease_until <= now
    )


def validate_job_fence(job: Job, owner: str, fence: int, now: datetime) -> None:
    """Raises: FenceRejected para fence divergente; LeaseLost para dono ou prazo perdidos."""
    if job.fencing_token != fence:
        raise FenceRejected(ErrorCode.JOB_FENCE_REJECTED)
    if job.lease_owner != owner:
        raise LeaseLost(ErrorCode.JOB_OWNER_LOST)
    if job.lease_until is None or job.lease_until <= now:
        raise LeaseLost(ErrorCode.JOB_LEASE_EXPIRED)


def validate_unit_fence(unit: RunUnit, command: CommitRunUnit | FailRunUnit, now: datetime) -> None:
    """Raises: FenceRejected para fence ou dispatch divergentes; LeaseLost para dono ou prazo."""
    if unit.fencing_token != command.fencing_token:
        raise FenceRejected(ErrorCode.UNIT_FENCE_REJECTED)
    if unit.dispatch_id != command.dispatch_id:
        raise FenceRejected(ErrorCode.UNIT_DISPATCH_REJECTED)
    if unit.lease_owner != command.owner:
        raise LeaseLost(ErrorCode.UNIT_OWNER_LOST)
    if unit.lease_until is None or unit.lease_until <= now:
        raise LeaseLost(ErrorCode.UNIT_LEASE_EXPIRED)


def dispatch_is_live(dispatch: RunDispatch) -> bool:
    """Returns: Se o dispatch ainda aceita claim, commit e falha de unidade."""
    return dispatch.state in _LIVE_DISPATCH


def validate_dispatch_lease(dispatch: RunDispatch, dispatch_id: str, now: datetime) -> None:
    """Raises: FenceRejected para dispatch divergente; LeaseLost para terminal ou vencido."""
    if dispatch.dispatch_id != dispatch_id:
        raise FenceRejected(ErrorCode.DISPATCH_FENCE_REJECTED)
    if not dispatch_is_live(dispatch):
        raise LeaseLost(ErrorCode.DISPATCH_TERMINAL)
    if dispatch.lease_until <= now and dispatch.start_claim is None:
        raise LeaseLost(ErrorCode.DISPATCH_EXPIRED)


def failed_unit_state(run: Run, unit: RunUnit, retryable: bool) -> RunUnitState:
    """Returns: Estado da falha; dependência opcional degrada em vez de falhar."""
    if retryable:
        return RunUnitState.FAILED_RETRYABLE
    source = (unit.source_type, unit.file_subtype)
    dependency = next(
        (item for item in run.dependencies if (item.source_type, item.file_subtype) == source),
        None,
    )
    if dependency is not None and not dependency.required:
        return RunUnitState.SUCCEEDED_DEGRADED
    return RunUnitState.FAILED_FINAL


def job_item(job: Job) -> Item:
    """Returns: Job canônico com os índices de identidade RAW e de claim."""
    values = (job.tenant_id, job.source_type, job.file_subtype, job.competencia)
    identity = "RAW#" + "#".join(key_component(value) for value in values)
    attributes = {
        "gsi2pk": identity,
        "gsi2sk": (
            f"JOB#{timestamp(job.created_at)}#{key_component(job.agent_id)}#"
            f"{key_component(job.job_id)}"
        ),
    }
    if job.state in _INDEXED_JOBS:
        attributes |= {
            "gsi1pk": f"JOB_CLAIM#{key_component(job.tenant_id)}#{key_component(job.agent_id)}",
            "gsi1sk": f"{timestamp(job.created_at)}#{key_component(job.job_id)}",
        }
    key = entity_key(job.tenant_id, "JOB", job.job_id)
    return encode_model(job, "JOB", key, attributes)


def unit_item(unit: RunUnit) -> Item:
    """Returns: Unidade canônica com o índice dos itens do run."""
    attributes = {
        "gsi5pk": f"RUN_ITEMS#{key_component(unit.tenant_id)}#{key_component(unit.run_id)}",
        "gsi5sk": f"UNIT#{key_component(unit.unit_id)}",
    }
    key = unit_key(unit.tenant_id, unit.run_id, unit.unit_id)
    return encode_model(unit, "RUNUNIT", key, attributes)


def resync_key(job: Job) -> tuple[str, str]:
    """Returns: Chave do marcador de resync da identidade e do agente do job."""
    partition = raw_partition(job.tenant_id, job.source_type, job.file_subtype, job.competencia)
    return raw_resync_key(partition, job.agent_id)


def resync_action(table_name: str, job: Job, expected_marker: bool | None, now: datetime) -> Action:
    """Returns: Update que cria o marcador de resync se ausente, sob a presença esperada."""
    state = RawResyncState(
        tenant_id=job.tenant_id,
        agent_id=job.agent_id,
        source_type=job.source_type,
        file_subtype=job.file_subtype,
        competencia=job.competencia,
        required_since=now,
    )
    item = encode_model(state, "RAWRESYNCSTATE", resync_key(job))
    update: dict[str, Any] = {
        "TableName": table_name,
        "Key": {"pk": item["pk"], "sk": item["sk"]},
        "UpdateExpression": (
            "SET #entity = if_not_exists(#entity, :entity), "
            "#payload = if_not_exists(#payload, :payload)"
        ),
        "ExpressionAttributeNames": {"#entity": "entity", "#payload": "payload"},
        "ExpressionAttributeValues": {":entity": item["entity"], ":payload": item["payload"]},
    }
    if expected_marker is not None:
        existence = "exists" if expected_marker else "not_exists"
        update["ConditionExpression"] = f"attribute_{existence}(pk)"
    return {"Update": update}


def accepted_resync_actions(
    table_name: str, manifest: RawManifestRecord, marker_present: bool | None
) -> tuple[Action, ...]:
    """Returns: Delete condicional do marcador que um FULL aceito resolve."""
    if marker_present is None:
        return ()
    partition = raw_partition(
        manifest.tenant_id, manifest.source_type, manifest.file_subtype, manifest.competencia
    )
    key = raw_resync_key(partition, manifest.agent_id)
    existence = "exists" if marker_present else "not_exists"
    delete = {
        "TableName": table_name,
        "Key": {"pk": {"S": key[0]}, "sk": {"S": key[1]}},
        "ConditionExpression": f"attribute_{existence}(pk)",
    }
    return ({"Delete": delete},)


def commit_request_token(table_name: str, command: CommitRunUnit, event: OutboxEvent) -> str:
    """Returns: ClientRequestToken estável do commit da unidade na tabela."""
    values = (table_name, command.tenant_id, command.run_id, command.unit_id, event.event_id)
    return sha256(dumps(values, separators=(",", ":")).encode()).hexdigest()[:36]


def latest_job_action(
    store: ClaimStore, job: Job, expected_head_manifest_id: str | None, marker_present: bool | None
) -> Action:
    """Returns: Put ou check da cabeça LATEST_JOB do agente sob a guarda esperada."""
    partition = raw_partition(job.tenant_id, job.source_type, job.file_subtype, job.competencia)
    key = partition, f"LATEST_JOB#{key_component(job.agent_id)}"
    current_item = store.read(key)
    marker = encode_model(job, "JOB", key)
    if current_item is None:
        if expected_head_manifest_id is not None:
            raise Conflict(ErrorCode.TRANSACTION_CONFLICT)
        return put_action(store.table_name, marker, None)
    current = decode_model(current_item, Job)
    if expected_head_manifest_id is not None:
        if current.result_manifest_id != expected_head_manifest_id:
            raise Conflict(ErrorCode.TRANSACTION_CONFLICT)
        return put_action(store.table_name, marker, payload(current_item))
    if marker_present is not True and (current.created_at, current.job_id) >= (
        job.created_at,
        job.job_id,
    ):
        return check_action(store.table_name, current_item)
    return put_action(store.table_name, marker, payload(current_item))


def raw_resync_marker_present(store: ClaimStore, manifest: RawManifestRecord) -> bool | None:
    """Returns: Presença do marcador de resync para FULL; None para DELTA."""
    if manifest.snapshot_mode != "FULL":
        return None
    partition = raw_partition(
        manifest.tenant_id, manifest.source_type, manifest.file_subtype, manifest.competencia
    )
    return store.read(raw_resync_key(partition, manifest.agent_id)) is not None


def delta_resync_guard_actions(store: ClaimStore, command: CompleteJob) -> tuple[Action, ...]:
    """Returns: Check de ausência do marcador quando o DELTA guarda a cabeça."""
    if command.expected_head_manifest_id is None:
        return ()
    manifest = command.manifest
    partition = raw_partition(
        manifest.tenant_id, manifest.source_type, manifest.file_subtype, manifest.competencia
    )
    key = raw_resync_key(partition, manifest.agent_id)
    if store.read(key) is not None:
        raise Conflict(ErrorCode.TRANSACTION_CONFLICT)
    return (absent_check_action(store.table_name, key),)


def rejection_head_guard_actions(
    store: ClaimStore, job: Job, command: FailJob
) -> tuple[Action, ...]:
    """Returns: Guarda da cabeça observada pela rejeição sem marcador."""
    if command.expected_resync_marker is not False:
        return ()
    partition = raw_partition(job.tenant_id, job.source_type, job.file_subtype, job.competencia)
    key = partition, f"LATEST_JOB#{key_component(job.agent_id)}"
    item = store.read(key)
    expected = command.expected_head_manifest_id
    if item is None:
        if expected is not None:
            raise Conflict(ErrorCode.TRANSACTION_CONFLICT)
        return (absent_check_action(store.table_name, key),)
    if expected is None or decode_model(item, Job).result_manifest_id != expected:
        raise Conflict(ErrorCode.TRANSACTION_CONFLICT)
    return (check_action(store.table_name, item),)
