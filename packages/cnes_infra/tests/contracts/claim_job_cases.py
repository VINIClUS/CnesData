"""Casos do contrato de claims para jobs: lease, fence, conclusão e falha."""

from __future__ import annotations

from datetime import timedelta
from typing import TYPE_CHECKING, Any, Final

from cnes_domain.control_plane.commands import CompleteJob, FailJob, RenewJobLease
from cnes_domain.control_plane.enums import AgentState, JobState
from cnes_domain.control_plane.errors import Conflict, FenceRejected, LeaseLost
from cnes_domain.control_plane.errors import ControlPlaneErrorCode as ErrorCode
from cnes_domain.control_plane.queries import LatestSucceededJobQuery, RawManifestByIdQuery
from packages.cnes_infra.tests.contracts.claim_case import (
    EXPIRED,
    IDENTITY,
    LEASE,
    ClaimCase,
    outbox,
    rejects,
)
from packages.cnes_infra.tests.contracts.clock import (
    _TENANT,
    _agent,
    _claim_job,
    _event,
    _job,
    _raw_record,
)

if TYPE_CHECKING:
    from packages.cnes_infra.tests.contracts.claim_case import ClaimFaults
    from packages.cnes_infra.tests.contracts.clock import MutableClock


def manifest_of(snapshot_id: str = "result", agent_id: str = "agent-a") -> Any:
    return _raw_record(snapshot_id, agent_id, 1, _job("job-a").created_at)


def _job_view(adapter: Any) -> tuple[Any, ...]:
    latest = LatestSucceededJobQuery(IDENTITY, "agent-a")
    manifest = RawManifestByIdQuery(_TENANT, manifest_of().manifest_id)
    return (
        adapter.get_job(_TENANT, "job-a"),
        outbox(adapter),
        adapter.query_latest_succeeded_job(latest),
        adapter.query_raw_manifest_by_id(manifest),
    )


def leased_job(adapter: Any, clock: MutableClock, owner: str = "worker-a") -> Any:
    """Returns: Job job-a reivindicado pelo dono informado."""
    adapter.put_agent(_agent("agent-a"))
    if adapter.get_job(_TENANT, "job-a") is None:
        adapter.create_job(_job("job-a"), _event("job-created"))
    claimed = adapter.claim_job(_claim_job("job-a", owner, clock))
    assert claimed is not None
    return claimed


def complete_command(owner: str, fence: int, manifest: Any = None) -> CompleteJob:
    """Returns: Conclusão do job-a com o manifesto informado."""
    return CompleteJob(
        tenant_id=_TENANT,
        job_id="job-a",
        owner=owner,
        fencing_token=fence,
        manifest=manifest or manifest_of(),
    )


def fail_command(owner: str, fence: int, retryable: bool = True) -> FailJob:
    """Returns: Falha do job-a."""
    error_code = "retry" if retryable else "permanent"
    return FailJob(
        tenant_id=_TENANT,
        job_id="job-a",
        owner=owner,
        fencing_token=fence,
        error_code=error_code,
        retryable=retryable,
    )


def _job_rejections(
    adapter: Any,
    clock: MutableClock,
    lease: tuple[str, int],
    error: tuple[type[Conflict], ErrorCode],
) -> None:
    owner, fence = lease
    renew = RenewJobLease(
        tenant_id=_TENANT,
        job_id="job-a",
        owner=owner,
        fencing_token=fence,
        now=clock.now(),
        lease_seconds=60,
    )
    actions = (
        lambda: adapter.renew_job_lease(renew),
        lambda: adapter.complete_job(complete_command(owner, fence), _event("rejected-complete")),
        lambda: adapter.fail_job(fail_command(owner, fence), _event("rejected-fail")),
    )
    for action in actions:
        before = _job_view(adapter)
        rejects(*error, action)
        assert _job_view(adapter) == before


def _claim_job_exige_agente_ativo(adapter: Any, clock: MutableClock, _: ClaimFaults) -> None:
    adapter.put_agent(_agent("agent-a", AgentState.REVOKED))
    adapter.create_job(_job("job-a"), _event("job-created"))
    assert adapter.claim_job(_claim_job("job-a", "worker-a", clock)) is None
    assert adapter.get_job(_TENANT, "job-a") == _job("job-a")
    adapter.put_agent(_agent("agent-a"))
    assert adapter.claim_job(_claim_job("job-a", "worker-a", clock)) is not None


def _claim_job_concede_lease_com_novo_fence(
    adapter: Any, clock: MutableClock, _: ClaimFaults
) -> None:
    assert adapter.claim_job(_claim_job("job-a", "worker-a", clock)) is None
    adapter.put_agent(_agent("agent-a"))
    adapter.create_job(_job("job-a"), _event("job-created"))
    skewed = _claim_job("job-a", "worker-a", clock).model_copy(
        update={"now": clock.now() - timedelta(hours=1)}
    )
    claimed = adapter.claim_job(skewed)
    expected = _job("job-a").model_copy(
        update={
            "state": JobState.LEASED,
            "attempt": 1,
            "fencing_token": 1,
            "lease_owner": "worker-a",
            "lease_until": clock.now() + LEASE,
        }
    )
    assert claimed == expected
    assert adapter.get_job(_TENANT, "job-a") == expected


def _claim_job_nao_toma_lease_vivo(adapter: Any, clock: MutableClock, _: ClaimFaults) -> None:
    leased = leased_job(adapter, clock)
    future = _claim_job("job-a", "worker-b", clock).model_copy(
        update={"now": clock.now() + EXPIRED}
    )
    assert adapter.claim_job(future) is None
    assert adapter.get_job(_TENANT, "job-a") == leased
    clock.advance(EXPIRED)
    retried = adapter.claim_job(_claim_job("job-a", "worker-b", clock))
    assert retried is not None
    assert (retried.attempt, retried.fencing_token, retried.lease_owner) == (2, 2, "worker-b")


def _claim_job_limpa_erro_da_tentativa_anterior(
    adapter: Any, clock: MutableClock, _: ClaimFaults
) -> None:
    claimed = leased_job(adapter, clock)
    adapter.fail_job(fail_command("worker-a", claimed.fencing_token), _event("job-failed"))
    retried = leased_job(adapter, clock, "worker-b")
    assert (retried.state, retried.error_code) == (JobState.LEASED, None)
    assert adapter.get_job(_TENANT, "job-a") == retried


def _renovacao_de_job_usa_relogio_autoritativo(
    adapter: Any, clock: MutableClock, _: ClaimFaults
) -> None:
    claimed = leased_job(adapter, clock)
    clock.advance(timedelta(seconds=10))
    renewal = RenewJobLease(
        tenant_id=_TENANT,
        job_id="job-a",
        owner="worker-a",
        fencing_token=claimed.fencing_token,
        now=clock.now() - timedelta(hours=1),
        lease_seconds=60,
    )
    renewed = adapter.renew_job_lease(renewal)
    assert renewed == claimed.model_copy(update={"lease_until": clock.now() + 2 * LEASE})
    assert adapter.get_job(_TENANT, "job-a") == renewed


def _fence_antigo_do_job_e_recusado(adapter: Any, clock: MutableClock, _: ClaimFaults) -> None:
    leased_job(adapter, clock)
    clock.advance(EXPIRED)
    retried = leased_job(adapter, clock, "worker-b")
    stale = (FenceRejected, ErrorCode.JOB_FENCE_REJECTED)
    _job_rejections(adapter, clock, ("worker-a", 1), stale)
    _job_rejections(adapter, clock, ("worker-b", 1), stale)
    assert adapter.get_job(_TENANT, "job-a") == retried


def _dono_divergente_do_job_perde_o_lease(
    adapter: Any, clock: MutableClock, _: ClaimFaults
) -> None:
    claimed = leased_job(adapter, clock)
    lost = (LeaseLost, ErrorCode.JOB_OWNER_LOST)
    _job_rejections(adapter, clock, ("other", claimed.fencing_token), lost)


def _lease_expirado_do_job_recusa_operacoes(
    adapter: Any, clock: MutableClock, _: ClaimFaults
) -> None:
    claimed = leased_job(adapter, clock)
    clock.advance(EXPIRED)
    expired = (LeaseLost, ErrorCode.JOB_LEASE_EXPIRED)
    _job_rejections(adapter, clock, ("worker-a", claimed.fencing_token), expired)


def _agente_revogado_perde_o_lease_do_job(
    adapter: Any, clock: MutableClock, _: ClaimFaults
) -> None:
    claimed = leased_job(adapter, clock)
    adapter.put_agent(_agent("agent-a", AgentState.REVOKED))
    revoked = (LeaseLost, ErrorCode.AGENT_REVOKED)
    _job_rejections(adapter, clock, ("worker-a", claimed.fencing_token), revoked)


def _assert_completed(adapter: Any, claimed: Any, event: Any) -> None:
    manifest = manifest_of()
    expected = claimed.model_copy(
        update={
            "state": JobState.SUCCEEDED,
            "lease_owner": None,
            "lease_until": None,
            "result_manifest_id": manifest.manifest_id,
            "result_manifest_key": manifest.manifest_key,
        }
    )
    job, events, latest, recorded = _job_view(adapter)
    assert (job, latest, recorded) == (expected, expected, manifest)
    assert events.count(event) == 1


def _conclusao_grava_job_manifesto_e_evento(
    adapter: Any, clock: MutableClock, _: ClaimFaults
) -> None:
    claimed = leased_job(adapter, clock)
    event = _event("job-completed")
    completed = adapter.complete_job(complete_command("worker-a", claimed.fencing_token), event)
    assert completed == adapter.get_job(_TENANT, "job-a")
    _assert_completed(adapter, claimed, event)


def _conclusao_recusa_manifesto_de_outra_identidade(
    adapter: Any, clock: MutableClock, _: ClaimFaults
) -> None:
    claimed = leased_job(adapter, clock)
    adapter.put_agent(_agent("agent-b"))
    foreign = manifest_of(agent_id="agent-b")
    command = complete_command("worker-a", claimed.fencing_token, foreign)
    before = _job_view(adapter)
    rejects(
        Conflict,
        ErrorCode.MANIFEST_IDENTITY_CONFLICT,
        lambda: adapter.complete_job(command, _event("foreign-complete")),
    )
    assert _job_view(adapter) == before
    lookup = RawManifestByIdQuery(_TENANT, foreign.manifest_id)
    assert adapter.query_raw_manifest_by_id(lookup) is None


def _conclusao_reconhece_transacao_ja_aplicada(
    adapter: Any, clock: MutableClock, faults: ClaimFaults
) -> None:
    claimed = leased_job(adapter, clock)
    event = _event("job-completed")
    faults.conflict_after_apply()
    completed = adapter.complete_job(complete_command("worker-a", claimed.fencing_token), event)
    assert completed.state is JobState.SUCCEEDED
    assert completed == adapter.get_job(_TENANT, "job-a")
    assert outbox(adapter).count(event) == 1


def _full_antigo_sem_marcador_nao_regride_a_cabeca(
    adapter: Any, clock: MutableClock, _: ClaimFaults
) -> None:
    adapter.put_agent(_agent("agent-a"))
    new = _job("job-new")
    old = _job("job-old").model_copy(update={"created_at": new.created_at - timedelta(hours=1)})
    fences: dict[str, int] = {}
    for job in (old, new):
        adapter.create_job(job, _event(f"created-{job.job_id}"))
        claimed = adapter.claim_job(_claim_job(job.job_id, "worker-a", clock))
        fences[job.job_id] = claimed.fencing_token
    for job in (new, old):
        command = CompleteJob(
            tenant_id=_TENANT,
            job_id=job.job_id,
            owner="worker-a",
            fencing_token=fences[job.job_id],
            manifest=_raw_record(f"snap-{job.job_id}", "agent-a", 1, job.created_at),
        )
        adapter.complete_job(command, _event(f"done-{job.job_id}"))
    assert adapter.get_job(_TENANT, "job-old").state is JobState.SUCCEEDED
    latest = adapter.query_latest_succeeded_job(LatestSucceededJobQuery(IDENTITY, "agent-a"))
    assert latest is not None
    assert latest.job_id == "job-new"


def _falha_de_job_distingue_retentavel_de_final(
    adapter: Any, clock: MutableClock, _: ClaimFaults
) -> None:
    claimed = leased_job(adapter, clock)
    retry_event = _event("job-failed-retryable")
    failed = adapter.fail_job(fail_command("worker-a", claimed.fencing_token), retry_event)
    assert failed == claimed.model_copy(
        update={
            "state": JobState.FAILED_RETRYABLE,
            "lease_owner": None,
            "lease_until": None,
            "error_code": "retry",
        }
    )
    assert adapter.list_claimable_jobs(_TENANT, "agent-a", 10) == (failed,)
    retried = leased_job(adapter, clock, "worker-b")
    final_event = _event("job-failed-final")
    final = adapter.fail_job(fail_command("worker-b", retried.fencing_token, False), final_event)
    assert (final.state, final.error_code, final.lease_owner) == (
        JobState.FAILED_FINAL,
        "permanent",
        None,
    )
    assert adapter.get_job(_TENANT, "job-a") == final
    assert adapter.list_claimable_jobs(_TENANT, "agent-a", 10) == ()
    assert (outbox(adapter).count(retry_event), outbox(adapter).count(final_event)) == (1, 1)


def _leased_full(adapter: Any, clock: MutableClock, job: Any) -> Any:
    adapter.create_job(job, _event(f"created-{job.job_id}"))
    claimed = adapter.claim_job(_claim_job(job.job_id, "worker-a", clock))
    return CompleteJob(
        tenant_id=_TENANT,
        job_id=job.job_id,
        owner="worker-a",
        fencing_token=claimed.fencing_token,
        manifest=_raw_record(f"snap-{job.job_id}", "agent-a", 1, job.created_at),
    )


def _conclusao_reconhece_resposta_perdida(
    adapter: Any, clock: MutableClock, faults: ClaimFaults
) -> None:
    adapter.put_agent(_agent("agent-a"))
    new = _job("job-new")
    old = _job("job-old").model_copy(update={"created_at": new.created_at - timedelta(hours=1)})
    commands = [_leased_full(adapter, clock, job) for job in (new, old)]
    for command in commands:
        event = _event(f"done-{command.job_id}")
        faults.lose_response()
        completed = adapter.complete_job(command, event)
        assert completed == adapter.get_job(_TENANT, command.job_id)
        assert (completed.state, outbox(adapter).count(event)) == (JobState.SUCCEEDED, 1)


def _falha_de_job_reconhece_escrita_ja_aplicada(
    adapter: Any, clock: MutableClock, faults: ClaimFaults
) -> None:
    for arm, retryable in ((faults.lose_response, True), (faults.conflict_after_apply, False)):
        claimed = leased_job(adapter, clock)
        event = _event(f"failed-{claimed.fencing_token}")
        arm()
        command = fail_command("worker-a", claimed.fencing_token, retryable)
        failed = adapter.fail_job(command, event)
        assert failed == adapter.get_job(_TENANT, "job-a")
        assert (failed.error_code, outbox(adapter).count(event)) == (command.error_code, 1)


JOB_CASES: Final = (
    ClaimCase("claim_job_exige_agente_ativo", _claim_job_exige_agente_ativo),
    ClaimCase("claim_job_concede_lease_com_novo_fence", _claim_job_concede_lease_com_novo_fence),
    ClaimCase("claim_job_nao_toma_lease_vivo", _claim_job_nao_toma_lease_vivo),
    ClaimCase(
        "claim_job_limpa_erro_da_tentativa_anterior", _claim_job_limpa_erro_da_tentativa_anterior
    ),
    ClaimCase(
        "renovacao_de_job_usa_relogio_autoritativo", _renovacao_de_job_usa_relogio_autoritativo
    ),
    ClaimCase("fence_antigo_do_job_e_recusado", _fence_antigo_do_job_e_recusado),
    ClaimCase("dono_divergente_do_job_perde_o_lease", _dono_divergente_do_job_perde_o_lease),
    ClaimCase("lease_expirado_do_job_recusa_operacoes", _lease_expirado_do_job_recusa_operacoes),
    ClaimCase("agente_revogado_perde_o_lease_do_job", _agente_revogado_perde_o_lease_do_job),
    ClaimCase("conclusao_grava_job_manifesto_e_evento", _conclusao_grava_job_manifesto_e_evento),
    ClaimCase(
        "conclusao_recusa_manifesto_de_outra_identidade",
        _conclusao_recusa_manifesto_de_outra_identidade,
    ),
    ClaimCase(
        "full_antigo_sem_marcador_nao_regride_a_cabeca",
        _full_antigo_sem_marcador_nao_regride_a_cabeca,
    ),
    ClaimCase(
        "conclusao_reconhece_transacao_ja_aplicada", _conclusao_reconhece_transacao_ja_aplicada
    ),
    ClaimCase(
        "falha_de_job_distingue_retentavel_de_final", _falha_de_job_distingue_retentavel_de_final
    ),
    ClaimCase("conclusao_reconhece_resposta_perdida", _conclusao_reconhece_resposta_perdida),
    ClaimCase(
        "falha_de_job_reconhece_escrita_ja_aplicada", _falha_de_job_reconhece_escrita_ja_aplicada
    ),
)
