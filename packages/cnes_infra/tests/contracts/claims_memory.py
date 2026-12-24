"""Claims do fake em memória com as regras de lease e fence do adapter DynamoDB."""

from __future__ import annotations

from datetime import timedelta
from typing import TYPE_CHECKING, Any

from cnes_domain.control_plane.enums import AgentState, DispatchState, JobState, RunState
from cnes_domain.control_plane.enums import RunUnitState as UnitState
from cnes_domain.control_plane.errors import Conflict, FenceRejected, LeaseLost, NotFound
from cnes_domain.control_plane.errors import ControlPlaneErrorCode as ErrorCode
from cnes_domain.control_plane.transitions import transition_run_unit

if TYPE_CHECKING:
    from collections.abc import Callable

    from cnes_domain.kernel.types import TenantId
    from packages.cnes_infra.tests.contracts.clock import MutableClock

_LIVE_DISPATCH = {DispatchState.RESERVED, DispatchState.STARTING, DispatchState.STARTED}


class MemoryClaims:
    clock: MutableClock
    mutation: str | None
    agents: dict[tuple[str, str], Any]
    jobs: dict[tuple[str, str], Any]
    raw_records: list[Any]
    runs: dict[tuple[str, str], Any]
    units: dict[tuple[str, str, str], Any]
    dispatches: dict[tuple[str, str], Any]
    outbox: dict[str, Any]
    get_agent: Callable[[TenantId, str], Any]
    get_job: Callable[[TenantId, str], Any]
    get_run: Callable[[TenantId, str], Any]
    put_run: Callable[[Any], None]

    def list_claimable_jobs(
        self, tenant_id: TenantId, agent_id: str, limit: int
    ) -> tuple[Any, ...]:
        agent = self.get_agent(tenant_id, agent_id)
        if agent is None or agent.state is AgentState.REVOKED:
            return ()
        values = [
            job
            for job in self.jobs.values()
            if job.tenant_id == tenant_id and job.agent_id == agent_id and self._job_claimable(job)
        ]
        return tuple(sorted(values, key=lambda item: (item.created_at, item.job_id))[:limit])

    def _job_claimable(self, job: Any) -> bool:
        retryable = job.state in {JobState.PENDING, JobState.FAILED_RETRYABLE}
        expired = job.state is JobState.LEASED and job.lease_until <= self.clock.now()
        return retryable or expired

    def claim_job(self, command: Any) -> Any | None:
        job = self.get_job(command.tenant_id, command.job_id)
        if job is None or not self._agent_can_claim(job) or not self._job_claimable(job):
            return None
        return self._lease_job(job, command)

    def _agent_can_claim(self, job: Any) -> bool:
        agent = self.get_agent(job.tenant_id, job.agent_id)
        return agent is not None and agent.state is AgentState.ACTIVE

    def _lease_job(self, job: Any, command: Any) -> Any:
        claimed = job.model_copy(
            update={
                "state": JobState.LEASED,
                "attempt": job.attempt + 1,
                "fencing_token": job.fencing_token + 1,
                "lease_owner": command.owner,
                "lease_until": self.clock.now() + timedelta(seconds=command.lease_seconds),
                "error_code": None,
            }
        )
        self.jobs[(job.tenant_id, job.job_id)] = claimed
        return claimed

    def _leased_job(self, command: Any) -> Any:
        job = self.get_job(command.tenant_id, command.job_id)
        if job is None:
            raise NotFound(ErrorCode.JOB_MISSING)
        if job.state is not JobState.LEASED:
            raise LeaseLost(ErrorCode.JOB_NOT_LEASED)
        self._check_job_lease(job, command)
        self._check_job_agent(job)
        return job

    def _check_job_agent(self, job: Any) -> None:
        agent = self.get_agent(job.tenant_id, job.agent_id)
        if agent is None or agent.state is not AgentState.ACTIVE:
            raise LeaseLost(ErrorCode.AGENT_REVOKED)

    def _check_job_lease(self, job: Any, command: Any) -> None:
        if job.fencing_token != command.fencing_token:
            raise FenceRejected(ErrorCode.JOB_FENCE_REJECTED)
        if job.lease_owner != command.owner:
            raise LeaseLost(ErrorCode.JOB_OWNER_LOST)
        if job.lease_until <= self.clock.now():
            raise LeaseLost(ErrorCode.JOB_LEASE_EXPIRED)

    def renew_job_lease(self, command: Any) -> Any:
        job = self._leased_job(command)
        lease_until = self.clock.now() + timedelta(seconds=command.lease_seconds)
        renewed = job.model_copy(update={"lease_until": lease_until})
        self.jobs[(job.tenant_id, job.job_id)] = renewed
        return renewed

    def fail_job(self, command: Any, event: Any) -> Any:
        job = self._leased_job(command)
        state = JobState.FAILED_RETRYABLE if command.retryable else JobState.FAILED_FINAL
        failed = job.model_copy(
            update={
                "state": state,
                "lease_owner": None,
                "lease_until": None,
                "error_code": command.error_code,
            }
        )
        self.jobs[(job.tenant_id, job.job_id)] = failed
        self.outbox[event.event_id] = event
        return failed

    def complete_job(self, command: Any, event: Any) -> Any:
        current = self.get_job(command.tenant_id, command.job_id)
        if self.mutation == "authorization_jobs" and current.lease_until <= self.clock.now():
            self.raw_records.append(command.manifest)
            self.outbox[event.event_id] = event
        job = self._leased_job(command)
        manifest = command.manifest
        self._check_manifest_identity(job, manifest)
        completed = job.model_copy(
            update={
                "state": JobState.SUCCEEDED,
                "lease_owner": None,
                "lease_until": None,
                "result_manifest_id": manifest.manifest_id,
                "result_manifest_key": manifest.manifest_key,
            }
        )
        self.jobs[(job.tenant_id, job.job_id)] = completed
        self.raw_records.append(manifest)
        self.outbox[event.event_id] = event
        return completed

    def _check_manifest_identity(self, job: Any, manifest: Any) -> None:
        identity = (job.agent_id, job.source_type, job.file_subtype, job.competencia)
        source = (manifest.agent_id, manifest.source_type, manifest.file_subtype)
        if identity != (*source, manifest.competencia):
            raise Conflict(ErrorCode.MANIFEST_IDENTITY_CONFLICT)

    def _leased_unit(self, command: Any) -> tuple[Any, Any]:
        unit = self.units.get((command.tenant_id, command.run_id, command.unit_id))
        run = self.get_run(command.tenant_id, command.run_id)
        dispatch = self.dispatches.get((command.tenant_id, command.run_id))
        if self.mutation != "unit_fences":
            if run is None or dispatch is None or unit is None:
                raise NotFound(ErrorCode.UNIT_CONTEXT_MISSING)
            self._check_run(run)
            self._check_dispatch(dispatch, command)
            self._check_unit_lease(unit, command)
        if unit is None:
            raise LeaseLost(ErrorCode.UNIT_MISSING)
        return unit, run

    def _check_run(self, run: Any) -> None:
        if run.state is not RunState.PROCESSING:
            raise LeaseLost(ErrorCode.RUN_NOT_PROCESSING)

    def _check_dispatch(self, dispatch: Any, command: Any) -> None:
        if dispatch.dispatch_id != command.dispatch_id:
            raise FenceRejected(ErrorCode.DISPATCH_FENCE_REJECTED)
        if dispatch.state not in _LIVE_DISPATCH:
            raise LeaseLost(ErrorCode.DISPATCH_TERMINAL)
        if dispatch.lease_until <= self.clock.now() and dispatch.start_claim is None:
            raise LeaseLost(ErrorCode.DISPATCH_EXPIRED)

    def _check_unit_lease(self, unit: Any, command: Any) -> None:
        if unit.fencing_token != command.fencing_token:
            raise FenceRejected(ErrorCode.UNIT_FENCE_REJECTED)
        if unit.dispatch_id != command.dispatch_id:
            raise FenceRejected(ErrorCode.UNIT_DISPATCH_REJECTED)
        if unit.lease_owner != command.owner:
            raise LeaseLost(ErrorCode.UNIT_OWNER_LOST)
        if unit.lease_until <= self.clock.now():
            raise LeaseLost(ErrorCode.UNIT_LEASE_EXPIRED)

    def commit_run_unit(self, command: Any, event: Any) -> Any:
        unit, run = self._leased_unit(command)
        completed = transition_run_unit(unit, UnitState.SUCCEEDED, run).model_copy(
            update={
                "lease_owner": None,
                "lease_until": None,
                "output_manifests": command.output_manifests,
            }
        )
        self.units[(unit.tenant_id, unit.run_id, unit.unit_id)] = completed
        self.outbox[event.event_id] = event
        return completed

    def _failed_state(self, run: Any, unit: Any, retryable: bool) -> UnitState:
        optional = any(
            (dep.source_type, dep.file_subtype) == (unit.source_type, unit.file_subtype)
            and not dep.required
            for dep in run.dependencies
        )
        if retryable:
            return UnitState.FAILED_RETRYABLE
        if optional and self.mutation != "degraded_unit":
            return UnitState.SUCCEEDED_DEGRADED
        return UnitState.FAILED_FINAL

    def fail_run_unit(self, command: Any, event: Any) -> Any:
        unit, run = self._leased_unit(command)
        state = self._failed_state(run, unit, command.retryable)
        failed = unit.model_copy(
            update={"error_code": command.error_code, "lease_owner": None, "lease_until": None}
        )
        failed = transition_run_unit(failed, state, run)
        self.units[(unit.tenant_id, unit.run_id, unit.unit_id)] = failed
        if state is UnitState.SUCCEEDED_DEGRADED:
            self._record_missing_source(run, unit)
        self.outbox[event.event_id] = event
        return failed

    def _record_missing_source(self, run: Any, unit: Any) -> None:
        source = f"{unit.source_type}/{unit.file_subtype}"
        missing = tuple(sorted({*run.missing_sources, source}))
        self.put_run(run.model_copy(update={"missing_sources": missing}))
