"""Transações de jobs e unidades protegidas por lease e fencing."""

from __future__ import annotations

from datetime import timedelta
from hashlib import sha256
from json import dumps
from time import sleep
from typing import TYPE_CHECKING, Any

from botocore.exceptions import ClientError, ConnectionClosedError, ReadTimeoutError

from cnes_domain.control_plane.entities import Agent, Job, RawResyncState, Run, RunDispatch, RunUnit
from cnes_domain.control_plane.enums import (
    AgentState,
    DispatchState,
    JobState,
    RunState,
    RunUnitState,
)
from cnes_domain.control_plane.errors import Conflict, FenceRejected, LeaseLost, NotFound
from cnes_domain.control_plane.errors import ControlPlaneErrorCode as ErrorCode
from cnes_domain.control_plane.queries import LatestSucceededJobQuery, RawIdentity
from cnes_domain.control_plane.transitions import transition_job, transition_run_unit
from cnes_infra.control_plane.dynamodb_codec import (
    Action,
    Item,
    absent_check_action,
    check_action,
    decode_model,
    encode_model,
    payload,
    put_action,
)
from cnes_infra.control_plane.dynamodb_host import DynamoDBHost
from cnes_infra.control_plane.dynamodb_keys import (
    dispatch_key,
    entity_key,
    key_component,
    raw_manifest_lookup_key,
    raw_partition,
    raw_resync_key,
    run_entity_key,
    unit_key,
)

if TYPE_CHECKING:
    from cnes_domain.control_plane.commands import (
        ClaimJob,
        ClaimRunUnit,
        CommitRunUnit,
        CompleteJob,
        FailJob,
        FailRunUnit,
        RenewJobLease,
    )
    from cnes_domain.types import TenantId
    from cnes_infra.control_plane.dynamodb_billing import ClaimDeferred


class DynamoDBClaims(DynamoDBHost):
    """Implementa decisões protegidas por lease e fencing token."""
    def claim_job(self, command: ClaimJob) -> Job | None:
        """Reivindica um job elegível com novo fence."""
        now = self._clock()
        key = entity_key(command.tenant_id, "JOB", command.job_id)
        item = self._get_item(key)
        if item is None:
            return None
        job = decode_model(item, Job)
        agent_item = self._get_item(entity_key(command.tenant_id, "AGENT", job.agent_id))
        if agent_item is None or decode_model(agent_item, Agent).state is not AgentState.ACTIVE:
            return None
        if not self._job_is_claimable(job, now):
            return None
        leased = transition_job(job, JobState.LEASED) if job.state is not JobState.LEASED else job
        updated = leased.model_copy(
            update={
                "attempt": job.attempt + 1,
                "fencing_token": job.fencing_token + 1,
                "lease_owner": command.owner,
                "lease_until": now + timedelta(seconds=command.lease_seconds),
                "error_code": None,
            }
        )
        actions = (
            check_action(self._table_name, agent_item),
            put_action(self._table_name, self._job_item(updated), payload(item)),
        )
        try:
            self._transact(actions)
        except Conflict:
            return None
        return updated
    def renew_job_lease(self, command: RenewJobLease) -> Job:
        """Renova o lease de um job fenced."""
        now = self._clock()
        item, job = self._leased_job(command.tenant_id, command.job_id)
        self._validate_job_fence(job, command.owner, command.fencing_token, now)
        agent_item = self._active_agent_item(job)
        updated = job.model_copy(
            update={"lease_until": now + timedelta(seconds=command.lease_seconds)}
        )
        self._transact(
            (
                check_action(self._table_name, agent_item),
                put_action(self._table_name, self._job_item(updated), payload(item)),
            )
        )
        return updated
    def _complete_job_actions(
        self, command: CompleteJob, event: Any
    ) -> tuple[Job, tuple[Action, ...]]:
        item, job = self._leased_job(command.tenant_id, command.job_id)
        self._validate_job_fence(job, command.owner, command.fencing_token, self._clock())
        agent_item = self._active_agent_item(job)
        identity = (job.tenant_id, job.agent_id, job.source_type, job.file_subtype, job.competencia)
        manifest_identity = (command.manifest.tenant_id, command.manifest.agent_id,
                             command.manifest.source_type, command.manifest.file_subtype,
                             command.manifest.competencia)
        if identity != manifest_identity:
            raise Conflict(ErrorCode.MANIFEST_IDENTITY_CONFLICT)
        updated = Job.model_validate(
            job.model_dump() | {
                "state": JobState.SUCCEEDED,
                "lease_owner": None,
                "lease_until": None,
                "result_manifest_id": command.manifest.manifest_id,
                "result_manifest_key": command.manifest.manifest_key,
            }
        )
        resync_marker = self._raw_resync_marker_present(command.manifest)
        actions = (check_action(self._table_name, agent_item),
            put_action(self._table_name, self._job_item(updated), payload(item)),
            *self._raw_actions(command.manifest),
            self._latest_job_action(
                updated, command.expected_head_manifest_id, resync_marker),
            *self._delta_resync_guard_actions(command),
            *self._accepted_resync_actions(command.manifest, resync_marker),
            self._event_action(job.tenant_id, event),
        )
        return updated, actions

    def _delta_resync_guard_actions(self, command: CompleteJob) -> tuple[Action, ...]:
        if command.expected_head_manifest_id is None:
            return ()
        manifest = command.manifest
        partition = raw_partition(
            manifest.tenant_id, manifest.source_type,
            manifest.file_subtype, manifest.competencia,
        )
        key = raw_resync_key(partition, manifest.agent_id)
        if self._get_item(key) is not None:
            raise Conflict(ErrorCode.TRANSACTION_CONFLICT)
        return (absent_check_action(self._table_name, key),)

    def _complete_job_replay(self, command: CompleteJob, event: Any, updated: Job) -> bool:
        manifest = command.manifest
        identity = RawIdentity(
            command.tenant_id, manifest.source_type, manifest.file_subtype, manifest.competencia
        )
        return (
            self.get_job(command.tenant_id, command.job_id) == updated
            and self._get_model(
                raw_manifest_lookup_key(manifest.tenant_id, manifest.manifest_id),
                type(command.manifest),
            ) == command.manifest
            and self.query_latest_succeeded_job(
                LatestSucceededJobQuery(identity, manifest.agent_id)
            ) == updated
            and self._event_replay_matches(self._get_outbox_event(event.event_id), event)
        )
    def complete_job(self, command: CompleteJob, event: Any) -> Job:
        """Conclui job, manifesto e evento atomicamente."""
        conflict = None
        for _ in range(3):
            updated, actions = self._complete_job_actions(command, event)
            try:
                self._transact(actions)
            except Conflict as error:
                conflict = error
                if self._complete_job_replay(command, event, updated):
                    return updated
                continue
            return updated
        raise TimeoutError("transaction_contention") from conflict
    def fail_job(self, command: FailJob, event: Any) -> Job:
        """Falha um job leased e grava seu evento."""
        item, job = self._leased_job(command.tenant_id, command.job_id)
        self._validate_job_fence(job, command.owner, command.fencing_token, self._clock())
        agent_item = self._active_agent_item(job)
        state = JobState.FAILED_RETRYABLE if command.retryable else JobState.FAILED_FINAL
        updated = transition_job(job, state).model_copy(update={
            "lease_owner": None,
            "lease_until": None,
            "error_code": command.error_code,
            "rejected_manifest_sha256": command.rejected_manifest_sha256,
        })
        actions = [
            check_action(self._table_name, agent_item),
            put_action(self._table_name, self._job_item(updated), payload(item)),
        ]
        if command.rejected_manifest_sha256 is not None:
            actions.extend(self._rejection_head_guard_actions(job, command))
            actions.append(self._resync_action(job, command.expected_resync_marker))
        actions.append(self._event_action(job.tenant_id, event))
        self._transact(tuple(actions))
        return updated
    def _rejection_head_guard_actions(self, job: Job, command: FailJob) -> tuple[Action, ...]:
        if command.expected_resync_marker is not False:
            return ()
        partition = raw_partition(
            job.tenant_id, job.source_type, job.file_subtype, job.competencia
        )
        key = partition, f"LATEST_JOB#{key_component(job.agent_id)}"
        item = self._get_item(key)
        expected = command.expected_head_manifest_id
        if item is None:
            if expected is not None:
                raise Conflict(ErrorCode.TRANSACTION_CONFLICT)
            return (absent_check_action(self._table_name, key),)
        if expected is None or decode_model(item, Job).result_manifest_id != expected:
            raise Conflict(ErrorCode.TRANSACTION_CONFLICT)
        return (check_action(self._table_name, item),)
    def _resync_action(self, job: Job, expected_marker: bool | None = None) -> Action:
        key = self._resync_key(job)
        state = RawResyncState(
            tenant_id=job.tenant_id, agent_id=job.agent_id,
            source_type=job.source_type, file_subtype=job.file_subtype,
            competencia=job.competencia, required_since=self._clock(),
        )
        item = encode_model(state, "RAWRESYNCSTATE", key)
        update: dict[str, Any] = {
            "TableName": self._table_name,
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
    @staticmethod
    def _resync_key(job: Job) -> tuple[str, str]:
        partition = raw_partition(
            job.tenant_id, job.source_type, job.file_subtype, job.competencia)
        return raw_resync_key(partition, job.agent_id)
    def _leased_job(self, tenant_id: TenantId, job_id: str) -> tuple[Item, Job]:
        item = self._get_item(entity_key(tenant_id, "JOB", job_id))
        if item is None:
            raise NotFound(ErrorCode.JOB_MISSING)
        job = decode_model(item, Job)
        if job.state is not JobState.LEASED:
            raise LeaseLost(ErrorCode.JOB_NOT_LEASED)
        return item, job
    @staticmethod
    def _validate_job_fence(job: Job, owner: str, fence: int, now: Any) -> None:
        if job.fencing_token != fence:
            raise FenceRejected(ErrorCode.JOB_FENCE_REJECTED)
        if job.lease_owner != owner:
            raise LeaseLost(ErrorCode.JOB_OWNER_LOST)
        if job.lease_until is None or job.lease_until <= now:
            raise LeaseLost(ErrorCode.JOB_LEASE_EXPIRED)
    def _active_agent_item(self, job: Job) -> Item:
        item = self._get_item(entity_key(job.tenant_id, "AGENT", job.agent_id))
        if item is None or decode_model(item, Agent).state is not AgentState.ACTIVE:
            raise LeaseLost(ErrorCode.AGENT_REVOKED)
        return item
    def _claim_run_unit_once(self, command: ClaimRunUnit) -> RunUnit | ClaimDeferred | None:
        context = self._unit_claim_context(command)
        if context is None:
            return None
        run_item, dispatch_item, unit_item, unit = context
        billing = self._claim_billing_checks(dispatch_item)
        if not isinstance(billing, list):
            return billing
        leased = (
            transition_run_unit(unit, RunUnitState.LEASED)
            if unit.state is not RunUnitState.LEASED
            else unit
        )
        updated = leased.model_copy(
            update={
                "attempt": unit.attempt + 1,
                "fencing_token": unit.fencing_token + 1,
                "lease_owner": command.owner,
                "lease_until": command.now + timedelta(seconds=command.lease_seconds),
                "dispatch_id": command.dispatch_id,
                "error_code": None,
            }
        )
        actions = (
            check_action(self._table_name, run_item),
            check_action(self._table_name, dispatch_item),
            put_action(self._table_name, self._unit_item(updated), payload(unit_item)),
            *billing,
        )
        try:
            self._transact(actions)
        except Conflict:
            return None
        return updated
    def _unit_claim_context(self, command: ClaimRunUnit) -> tuple[Any, ...] | None:
        run_item = self._get_item(run_entity_key(command.tenant_id, command.run_id))
        dispatch_item = self._get_item(dispatch_key(command.tenant_id, command.run_id))
        unit_item = self._get_item(unit_key(command.tenant_id, command.run_id, command.unit_id))
        if run_item is None or dispatch_item is None or unit_item is None:
            return None
        run = decode_model(run_item, Run)
        dispatch = decode_model(dispatch_item, RunDispatch)
        unit = decode_model(unit_item, RunUnit)
        if (
            run.state is not RunState.PROCESSING
            or dispatch.dispatch_id != command.dispatch_id
            or dispatch.state not in {
                DispatchState.RESERVED, DispatchState.STARTING, DispatchState.STARTED
            }
            or dispatch.lease_until <= command.now
            or command.unit_id not in dispatch.unit_ids
            or not self._unit_is_claimable(unit, command.now)
        ):
            return None
        return run_item, dispatch_item, unit_item, unit
    def commit_run_unit(self, command: CommitRunUnit, event: Any) -> RunUnit:
        """Confirma a saída de uma unidade fenced."""
        context = self._leased_unit_context(command)
        run_item, dispatch_item, unit_item, run, unit = context
        candidate = unit.model_copy(
            update={
                "output_manifests": command.output_manifests,
                "lease_owner": None,
                "lease_until": None,
            }
        )
        updated = transition_run_unit(candidate, RunUnitState.SUCCEEDED, run)
        actions = (
            check_action(self._table_name, run_item),
            check_action(self._table_name, dispatch_item),
            put_action(self._table_name, self._unit_item(updated), payload(unit_item)),
            self._event_action(command.tenant_id, event),
            *self._unit_billing_checks(command),
        )
        token = self._commit_client_request_token(command, event)
        try:
            self._transact(actions, token)
        except (ConnectionClosedError, ReadTimeoutError, ClientError) as error:
            if isinstance(error, ClientError) and not self._is_retryable_client_error(error):
                raise
            if isinstance(error, ClientError) and self._is_transaction_in_progress(error):
                sleep(5)
            try:
                self._retry_commit_transaction(actions, token)
            except (ConnectionClosedError, ReadTimeoutError, ClientError) as retry_error:
                if isinstance(retry_error, ClientError) and not self._is_retryable_client_error(
                    retry_error
                ):
                    raise
                if self._commit_run_unit_replay(command, event, updated):
                    return updated
                raise
            except Conflict:
                if self._commit_run_unit_replay(command, event, updated):
                    return updated
                raise
        except Conflict:
            if self._commit_run_unit_replay(command, event, updated):
                return updated
            raise
        return updated

    def _commit_client_request_token(self, command: CommitRunUnit, event: Any) -> str:
        values = (
            self._table_name, command.tenant_id, command.run_id, command.unit_id, event.event_id,
        )
        return sha256(dumps(values, separators=(",", ":")).encode()).hexdigest()[:36]

    @staticmethod
    def _is_server_error(error: ClientError) -> bool:
        status = error.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
        return isinstance(status, int) and 500 <= status < 600

    def _retry_commit_transaction(self, actions: tuple[Action, ...], token: str) -> None:
        try:
            self._transact(actions, token)
        except ClientError as error:
            if not self._is_transaction_in_progress(error):
                raise
            sleep(5)
            self._transact(actions, token)

    @classmethod
    def _is_retryable_client_error(cls, error: ClientError) -> bool:
        return cls._is_server_error(error) or cls._is_transaction_in_progress(error)

    @staticmethod
    def _is_transaction_in_progress(error: ClientError) -> bool:
        return error.response.get("Error", {}).get("Code") == "TransactionInProgressException"

    def _commit_run_unit_replay(
        self, command: CommitRunUnit, event: Any, updated: RunUnit
    ) -> bool:
        winner = self._get_model(
            unit_key(command.tenant_id, command.run_id, command.unit_id), RunUnit
        )
        replayed = winner == updated and self._event_replay_matches(
            self._get_outbox_event(event.event_id), event
        )
        if not replayed:
            self._unit_billing_checks(command)
        return replayed
    def _fail_run_unit_actions(
        self, command: FailRunUnit, event: Any
    ) -> tuple[RunUnit, tuple[Action, ...]]:
        context = self._leased_unit_context(command)
        run_item, dispatch_item, unit_item, run, unit = context
        state = self._failed_unit_state(run, unit, command.retryable)
        candidate = unit.model_copy(
            update={
                "error_code": command.error_code,
                "lease_owner": None,
                "lease_until": None,
            }
        )
        updated = transition_run_unit(candidate, state, run)
        actions: list[Action] = [
            check_action(self._table_name, dispatch_item),
            put_action(self._table_name, self._unit_item(updated), payload(unit_item)),
        ]
        if state is RunUnitState.SUCCEEDED_DEGRADED:
            source = f"{unit.source_type}/{unit.file_subtype}"
            missing = tuple(sorted({*run.missing_sources, source}))
            updated_run = run.model_copy(update={"missing_sources": missing})
            actions.append(
                put_action(self._table_name, self._run_item(updated_run), payload(run_item))
            )
        else:
            actions.append(check_action(self._table_name, run_item))
        actions.append(self._event_action(command.tenant_id, event))
        actions.extend(self._unit_billing_checks(command))
        return updated, tuple(actions)
    def fail_run_unit(self, command: FailRunUnit, event: Any) -> RunUnit:
        """Falha ou degrada uma unidade fenced."""
        updated, actions = self._fail_run_unit_actions(command, event)
        try:
            self._transact(actions)
        except Conflict:
            self._unit_billing_checks(command)
            updated, actions = self._fail_run_unit_actions(command, event)
            self._transact(actions)
        return updated
    def _leased_unit_context(self, command: Any) -> tuple[Any, ...]:
        run_item = self._get_item(run_entity_key(command.tenant_id, command.run_id))
        dispatch_item = self._get_item(dispatch_key(command.tenant_id, command.run_id))
        unit_item = self._get_item(unit_key(command.tenant_id, command.run_id, command.unit_id))
        if run_item is None or dispatch_item is None or unit_item is None:
            raise NotFound(ErrorCode.UNIT_CONTEXT_MISSING)
        run = decode_model(run_item, Run)
        dispatch = decode_model(dispatch_item, RunDispatch)
        unit = decode_model(unit_item, RunUnit)
        if run.state is not RunState.PROCESSING:
            raise LeaseLost(ErrorCode.RUN_NOT_PROCESSING)
        self._validate_dispatch_lease(dispatch, command.dispatch_id, self._clock())
        self._validate_unit_fence(unit, command, self._clock())
        return run_item, dispatch_item, unit_item, run, unit
    @staticmethod
    def _validate_unit_fence(unit: RunUnit, command: Any, now: Any) -> None:
        if unit.fencing_token != command.fencing_token:
            raise FenceRejected(ErrorCode.UNIT_FENCE_REJECTED)
        if unit.dispatch_id != command.dispatch_id:
            raise FenceRejected(ErrorCode.UNIT_DISPATCH_REJECTED)
        if unit.lease_owner != command.owner:
            raise LeaseLost(ErrorCode.UNIT_OWNER_LOST)
        if unit.lease_until is None or unit.lease_until <= now:
            raise LeaseLost(ErrorCode.UNIT_LEASE_EXPIRED)

    @staticmethod
    def _failed_unit_state(run: Run, unit: RunUnit, retryable: bool) -> RunUnitState:
        if retryable:
            return RunUnitState.FAILED_RETRYABLE
        dependency = next(
            (
                item
                for item in run.dependencies
                if (item.source_type, item.file_subtype) == (unit.source_type, unit.file_subtype)
            ),
            None,
        )
        if dependency is not None and not dependency.required:
            return RunUnitState.SUCCEEDED_DEGRADED
        return RunUnitState.FAILED_FINAL
    @staticmethod
    def _unit_is_claimable(unit: RunUnit, now: Any) -> bool:
        return unit.state in {RunUnitState.PENDING, RunUnitState.FAILED_RETRYABLE} or (
            unit.state is RunUnitState.LEASED
            and unit.lease_until is not None
            and unit.lease_until <= now
        )
