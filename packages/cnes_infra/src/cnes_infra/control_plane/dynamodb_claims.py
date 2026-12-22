"""Transações de jobs e unidades protegidas por lease, fencing, retry e replay."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import timedelta
from time import sleep
from typing import TYPE_CHECKING, Final

from botocore.exceptions import ClientError, ConnectionClosedError, ReadTimeoutError

from cnes_domain.control_plane.entities import Agent, Job, Run, RunDispatch, RunUnit
from cnes_domain.control_plane.enums import (
    AgentState,
    JobState,
    RunState,
    RunUnitState,
)
from cnes_domain.control_plane.errors import Conflict, LeaseLost, NotFound
from cnes_domain.control_plane.errors import ControlPlaneErrorCode as ErrorCode
from cnes_domain.control_plane.transitions import transition_job, transition_run_unit
from cnes_infra.control_plane._claim_actions import (
    accepted_resync_actions,
    commit_request_token,
    delta_resync_guard_actions,
    dispatch_is_live,
    failed_unit_state,
    job_is_claimable,
    job_item,
    latest_job_action,
    raw_resync_marker_present,
    rejection_head_guard_actions,
    resync_action,
    unit_is_claimable,
    unit_item,
    validate_dispatch_lease,
    validate_job_fence,
    validate_unit_fence,
)
from cnes_infra.control_plane.dynamodb_codec import (
    check_action,
    decode_model,
    payload,
    put_action,
)
from cnes_infra.control_plane.dynamodb_keys import (
    dispatch_key,
    entity_key,
    raw_manifest_lookup_key,
    run_entity_key,
    unit_key,
)
from cnes_infra.control_plane.dynamodb_run_codec import run_item

if TYPE_CHECKING:
    from collections.abc import Callable
    from datetime import datetime

    from pydantic import BaseModel

    from cnes_domain.control_plane.commands import (
        ClaimJob,
        ClaimRunUnit,
        CommitRunUnit,
        CompleteJob,
        FailJob,
        FailRunUnit,
        RenewJobLease,
    )
    from cnes_domain.control_plane.entities import OutboxEvent, RawManifestRecord
    from cnes_domain.types import TenantId
    from cnes_infra.control_plane.dynamodb_billing import ClaimDeferred
    from cnes_infra.control_plane.dynamodb_codec import Action, Item

    type Key = tuple[str, str]
    type UnitCommand = CommitRunUnit | FailRunUnit
    type UnitContext = tuple[Item, Item, Item, Run, RunUnit]

_TRANSPORT: Final = (ConnectionClosedError, ReadTimeoutError, ClientError)
_IN_PROGRESS_WAIT_SECONDS: Final = 5


@dataclass(frozen=True, slots=True)
class ClaimStore:
    """Leitura forte, transação e itens compartilhados da tabela do plano de controle.

    Os passos se resolvem na construção do adapter: injete falhas no cliente, não nele.
    """

    table_name: str
    clock: Callable[[], datetime]
    read: Callable[[Key], Item | None]
    transact: Callable[[tuple[Action, ...], str | None], None]
    raw_actions: Callable[[RawManifestRecord], tuple[Action, ...]]
    event_action: Callable[[TenantId, OutboxEvent], Action]
    event_replayed: Callable[[OutboxEvent], bool]


@dataclass(frozen=True, slots=True)
class ClaimFences:
    """Fences de billing que o claim e a saída de uma unidade exigem."""

    claim: Callable[[Item], list[Action] | ClaimDeferred | None]
    unit: Callable[[UnitCommand], list[Action]]


def _is_in_progress(error: Exception) -> bool:
    code = error.response.get("Error", {}).get("Code") if isinstance(error, ClientError) else None
    return code == "TransactionInProgressException"


def _is_retryable(error: Exception) -> bool:
    if not isinstance(error, ClientError):
        return True
    status = error.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
    server_error = isinstance(status, int) and 500 <= status < 600
    return server_error or _is_in_progress(error)


class ClaimTransactions:
    """Claim, renovação, conclusão e falha de jobs e unidades sob lease e fencing token."""

    def __init__(self, store: ClaimStore, fences: ClaimFences) -> None:
        self._store = store
        self._fences = fences

    def claim_job(self, command: ClaimJob) -> Job | None:
        """Returns: Job com novo lease e fence, ou None se inelegível ou perdido na corrida."""
        now = self._store.clock()
        item = self._store.read(entity_key(command.tenant_id, "JOB", command.job_id))
        if item is None:
            return None
        job = decode_model(item, Job)
        agent_item = self._store.read(entity_key(command.tenant_id, "AGENT", job.agent_id))
        if agent_item is None or decode_model(agent_item, Agent).state is not AgentState.ACTIVE:
            return None
        if not job_is_claimable(job, now):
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
        try:
            self._transact(check_action(self._table, agent_item), self._job_put(updated, item))
        except Conflict:
            return None
        return updated

    def renew_job_lease(self, command: RenewJobLease) -> Job:
        """Raises: NotFound, FenceRejected ou LeaseLost se o lease não pertence ao comando."""
        now = self._store.clock()
        item, job = self._leased_job(command.tenant_id, command.job_id)
        validate_job_fence(job, command.owner, command.fencing_token, now)
        agent_item = self._active_agent_item(job)
        updated = job.model_copy(
            update={"lease_until": now + timedelta(seconds=command.lease_seconds)}
        )
        self._transact(check_action(self._table, agent_item), self._job_put(updated, item))
        return updated

    def complete_job(self, command: CompleteJob, event: OutboxEvent) -> Job:
        """Raises: TimeoutError após três conflitos sem replay da conclusão."""
        conflict = None
        for _ in range(3):
            updated, actions = self._complete_job_actions(command, event)
            try:
                self._transact(*actions)
            except (Conflict, *_TRANSPORT) as error:
                if _is_retryable(error) and self._complete_job_replay(command, event, updated):
                    return updated
                if not isinstance(error, Conflict):
                    raise
                conflict = error
                continue
            return updated
        raise TimeoutError("transaction_contention") from conflict

    def fail_job(self, command: FailJob, event: OutboxEvent) -> Job:
        """Raises: NotFound, FenceRejected, LeaseLost ou Conflict de guarda de resync."""
        item, job = self._leased_job(command.tenant_id, command.job_id)
        validate_job_fence(job, command.owner, command.fencing_token, self._store.clock())
        agent_item = self._active_agent_item(job)
        state = JobState.FAILED_RETRYABLE if command.retryable else JobState.FAILED_FINAL
        updated = transition_job(job, state).model_copy(
            update={
                "lease_owner": None,
                "lease_until": None,
                "error_code": command.error_code,
                "rejected_manifest_sha256": command.rejected_manifest_sha256,
            }
        )
        actions = [check_action(self._table, agent_item), self._job_put(updated, item)]
        if command.rejected_manifest_sha256 is not None:
            actions.extend(rejection_head_guard_actions(self._store, job, command))
            now = self._store.clock()
            actions.append(resync_action(self._table, job, command.expected_resync_marker, now))
        actions.append(self._store.event_action(job.tenant_id, event))
        self._write_once(tuple(actions), updated, event)
        return updated

    def claim_run_unit(self, command: ClaimRunUnit) -> RunUnit | ClaimDeferred | None:
        """Returns: Unidade com novo lease, adiamento de billing ou None se inelegível."""
        context = self._unit_claim_context(command)
        if context is None:
            return None
        parent_item, dispatch_item, item, unit = context
        billing = self._fences.claim(dispatch_item)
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
        checks = (check_action(self._table, parent_item), check_action(self._table, dispatch_item))
        try:
            self._transact(*checks, self._unit_put(updated, item), *billing)
        except Conflict:
            return None
        return updated

    def commit_run_unit(self, command: CommitRunUnit, event: OutboxEvent) -> RunUnit:
        """Raises: Conflict, ClientError ou erro de transporte sem replay do commit."""
        parent_item, dispatch_item, item, run, unit = self._leased_unit_context(command)
        candidate = unit.model_copy(
            update={
                "output_manifests": command.output_manifests,
                "lease_owner": None,
                "lease_until": None,
            }
        )
        updated = transition_run_unit(candidate, RunUnitState.SUCCEEDED, run)
        actions = (
            check_action(self._table, parent_item),
            check_action(self._table, dispatch_item),
            self._unit_put(updated, item),
            self._store.event_action(command.tenant_id, event),
            *self._fences.unit(command),
        )
        token = commit_request_token(self._table, command, event)
        try:
            self._commit_with_retry(actions, token)
        except (Conflict, *_TRANSPORT) as error:
            if not _is_retryable(error) or not self._commit_replayed(command, event, updated):
                raise
        return updated

    def fail_run_unit(self, command: FailRunUnit, event: OutboxEvent) -> RunUnit:
        """Raises: NotFound, FenceRejected, LeaseLost ou Conflict persistente."""
        updated, actions = self._fail_run_unit_actions(command, event)
        try:
            self._write_once(actions, updated, event)
        except Conflict:
            self._fences.unit(command)
            updated, actions = self._fail_run_unit_actions(command, event)
            self._write_once(actions, updated, event)
        return updated

    @property
    def _table(self) -> str:
        return self._store.table_name

    def _transact(self, *actions: Action) -> None:
        self._store.transact(actions, None)

    def _write_once(
        self, actions: tuple[Action, ...], written: Job | RunUnit, event: OutboxEvent
    ) -> None:
        try:
            self._transact(*actions)
        except (Conflict, *_TRANSPORT) as error:
            if not _is_retryable(error) or not self._applied(written, event):
                raise

    def _applied(self, written: Job | RunUnit, event: OutboxEvent) -> bool:
        if isinstance(written, Job):
            key = entity_key(written.tenant_id, "JOB", written.job_id)
        else:
            key = unit_key(written.tenant_id, written.run_id, written.unit_id)
        return self._model(key, type(written)) == written and self._store.event_replayed(event)

    def _job_put(self, job: Job, expected: Item) -> Action:
        return put_action(self._table, job_item(job), payload(expected))

    def _unit_put(self, unit: RunUnit, expected: Item) -> Action:
        return put_action(self._table, unit_item(unit), payload(expected))

    def _leased_job(self, tenant_id: TenantId, job_id: str) -> tuple[Item, Job]:
        item = self._store.read(entity_key(tenant_id, "JOB", job_id))
        if item is None:
            raise NotFound(ErrorCode.JOB_MISSING)
        job = decode_model(item, Job)
        if job.state is not JobState.LEASED:
            raise LeaseLost(ErrorCode.JOB_NOT_LEASED)
        return item, job

    def _active_agent_item(self, job: Job) -> Item:
        item = self._store.read(entity_key(job.tenant_id, "AGENT", job.agent_id))
        if item is None or decode_model(item, Agent).state is not AgentState.ACTIVE:
            raise LeaseLost(ErrorCode.AGENT_REVOKED)
        return item

    def _complete_job_actions(
        self, command: CompleteJob, event: OutboxEvent
    ) -> tuple[Job, tuple[Action, ...]]:
        item, job = self._leased_job(command.tenant_id, command.job_id)
        validate_job_fence(job, command.owner, command.fencing_token, self._store.clock())
        agent_item = self._active_agent_item(job)
        manifest = command.manifest
        identity = (job.tenant_id, job.agent_id, job.source_type, job.file_subtype, job.competencia)
        manifest_identity = (
            manifest.tenant_id,
            manifest.agent_id,
            manifest.source_type,
            manifest.file_subtype,
            manifest.competencia,
        )
        if identity != manifest_identity:
            raise Conflict(ErrorCode.MANIFEST_IDENTITY_CONFLICT)
        updated = Job.model_validate(
            job.model_dump()
            | {
                "state": JobState.SUCCEEDED,
                "lease_owner": None,
                "lease_until": None,
                "result_manifest_id": manifest.manifest_id,
                "result_manifest_key": manifest.manifest_key,
            }
        )
        marker = raw_resync_marker_present(self._store, manifest)
        actions = (
            check_action(self._table, agent_item),
            self._job_put(updated, item),
            *self._store.raw_actions(manifest),
            latest_job_action(self._store, updated, command.expected_head_manifest_id, marker),
            *delta_resync_guard_actions(self._store, command),
            *accepted_resync_actions(self._table, manifest, marker),
            self._store.event_action(job.tenant_id, event),
        )
        return updated, actions

    def _complete_job_replay(self, command: CompleteJob, event: OutboxEvent, updated: Job) -> bool:
        manifest = command.manifest
        lookup_key = raw_manifest_lookup_key(manifest.tenant_id, manifest.manifest_id)
        return (
            self._model(entity_key(command.tenant_id, "JOB", command.job_id), Job) == updated
            and self._model(lookup_key, type(manifest)) == manifest
            and self._store.event_replayed(event)
        )

    def _model[T: BaseModel](self, key: Key, model_type: type[T]) -> T | None:
        item = self._store.read(key)
        return decode_model(item, model_type) if item is not None else None

    def _unit_claim_context(self, command: ClaimRunUnit) -> tuple[Item, Item, Item, RunUnit] | None:
        parent_item = self._store.read(run_entity_key(command.tenant_id, command.run_id))
        dispatch_item = self._store.read(dispatch_key(command.tenant_id, command.run_id))
        item = self._store.read(unit_key(command.tenant_id, command.run_id, command.unit_id))
        if parent_item is None or dispatch_item is None or item is None:
            return None
        run = decode_model(parent_item, Run)
        dispatch = decode_model(dispatch_item, RunDispatch)
        unit = decode_model(item, RunUnit)
        claimable = (
            run.state is RunState.PROCESSING
            and dispatch.dispatch_id == command.dispatch_id
            and dispatch_is_live(dispatch)
            and dispatch.lease_until > command.now
            and command.unit_id in dispatch.unit_ids
            and unit_is_claimable(unit, command.now)
        )
        return (parent_item, dispatch_item, item, unit) if claimable else None

    def _leased_unit_context(self, command: UnitCommand) -> UnitContext:
        parent_item = self._store.read(run_entity_key(command.tenant_id, command.run_id))
        dispatch_item = self._store.read(dispatch_key(command.tenant_id, command.run_id))
        item = self._store.read(unit_key(command.tenant_id, command.run_id, command.unit_id))
        if parent_item is None or dispatch_item is None or item is None:
            raise NotFound(ErrorCode.UNIT_CONTEXT_MISSING)
        run = decode_model(parent_item, Run)
        dispatch = decode_model(dispatch_item, RunDispatch)
        unit = decode_model(item, RunUnit)
        if run.state is not RunState.PROCESSING:
            raise LeaseLost(ErrorCode.RUN_NOT_PROCESSING)
        validate_dispatch_lease(dispatch, command.dispatch_id, self._store.clock())
        validate_unit_fence(unit, command, self._store.clock())
        return parent_item, dispatch_item, item, run, unit

    def _commit_with_retry(self, actions: tuple[Action, ...], token: str) -> None:
        try:
            self._store.transact(actions, token)
        except _TRANSPORT as error:
            if not _is_retryable(error):
                raise
            if _is_in_progress(error):
                sleep(_IN_PROGRESS_WAIT_SECONDS)
            self._retry_in_progress(actions, token)

    def _retry_in_progress(self, actions: tuple[Action, ...], token: str) -> None:
        try:
            self._store.transact(actions, token)
        except ClientError as error:
            if not _is_in_progress(error):
                raise
            sleep(_IN_PROGRESS_WAIT_SECONDS)
            self._store.transact(actions, token)

    def _commit_replayed(
        self, command: CommitRunUnit, event: OutboxEvent, updated: RunUnit
    ) -> bool:
        winner = self._model(unit_key(command.tenant_id, command.run_id, command.unit_id), RunUnit)
        replayed = winner == updated and self._store.event_replayed(event)
        if not replayed:
            self._fences.unit(command)
        return replayed

    def _fail_run_unit_actions(
        self, command: FailRunUnit, event: OutboxEvent
    ) -> tuple[RunUnit, tuple[Action, ...]]:
        parent_item, dispatch_item, item, run, unit = self._leased_unit_context(command)
        state = failed_unit_state(run, unit, command.retryable)
        candidate = unit.model_copy(
            update={"error_code": command.error_code, "lease_owner": None, "lease_until": None}
        )
        updated = transition_run_unit(candidate, state, run)
        actions = [check_action(self._table, dispatch_item), self._unit_put(updated, item)]
        if state is RunUnitState.SUCCEEDED_DEGRADED:
            source = f"{unit.source_type}/{unit.file_subtype}"
            missing = tuple(sorted({*run.missing_sources, source}))
            updated_run = run.model_copy(update={"missing_sources": missing})
            actions.append(put_action(self._table, run_item(updated_run), payload(parent_item)))
        else:
            actions.append(check_action(self._table, parent_item))
        actions.append(self._store.event_action(command.tenant_id, event))
        actions.extend(self._fences.unit(command))
        return updated, tuple(actions)
