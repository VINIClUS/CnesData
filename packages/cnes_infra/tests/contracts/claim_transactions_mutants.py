"""Um mutante por caso do contrato de claims: um defeito plausível que só aquele caso mata.

Casos de regra mutam o fake em memória; casos de transporte mutam o ClaimTransactions do
adapter de produção sob moto, porque o fake não tem transporte. A guarda da cabeça
LATEST_JOB e o estado vivo do dispatch no claim de unidade mutam produção (C6 e C21 da
auditoria do #780): o fake deriva a cabeça dos jobs, sem item de cabeça.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import timedelta
from functools import partial
from typing import TYPE_CHECKING, Any, Final, Literal
from unittest.mock import patch

from botocore.exceptions import ConnectionClosedError, ReadTimeoutError

from cnes_domain.control_plane.entities import Job, RunUnit
from cnes_domain.control_plane.enums import JobState
from cnes_domain.control_plane.enums import RunUnitState as UnitState
from cnes_domain.control_plane.errors import Conflict, FenceRejected, LeaseLost
from cnes_domain.control_plane.errors import ControlPlaneErrorCode as ErrorCode
from cnes_infra.control_plane_store import dynamodb_claims
from packages.cnes_infra.tests.contracts.claims_memory import MemoryClaims

if TYPE_CHECKING:
    from collections.abc import Callable
    from contextlib import AbstractContextManager

    type Target = Literal["memory", "claims", "module"]

_BASE: Final = MemoryClaims
_RETRYABLE: Final = dynamodb_claims._is_retryable
_APPLIED: Final = dynamodb_claims.ClaimTransactions._applied
_LATEST_JOB_ACTION: Final = dynamodb_claims.latest_job_action


@dataclass(frozen=True, slots=True)
class Mutant:
    """Troca um único passo do fake, do ClaimTransactions ou do módulo de claims."""

    target: Target
    attribute: str
    mutated: Callable[..., Any]

    def install(self, adapter: Any) -> AbstractContextManager[Any]:
        """Returns: Contexto em que o passo mutado substitui o original."""
        if self.target == "module":
            return patch.object(dynamodb_claims, self.attribute, self.mutated)
        owner = adapter if self.target == "memory" else adapter._claims
        return patch.object(owner, self.attribute, partial(self.mutated, owner))


def _revoked_agent_claims(fake: Any, job: Any) -> bool:
    return True


def _lease_keeps(field: str) -> Callable[[Any, Any, Any], Any]:
    def mutated(fake: Any, job: Any, command: Any) -> Any:
        claimed = _BASE._lease_job(fake, job, command).model_copy(
            update={field: getattr(job, field)}
        )
        fake.jobs[(job.tenant_id, job.job_id)] = claimed
        return claimed

    return mutated


def _lease_by_reported_clock(fake: Any, job: Any, command: Any) -> Any:
    lease_until = command.now + timedelta(seconds=command.lease_seconds)
    claimed = _BASE._lease_job(fake, job, command).model_copy(update={"lease_until": lease_until})
    fake.jobs[(job.tenant_id, job.job_id)] = claimed
    return claimed


def _claim_by_reported_clock(fake: Any, command: Any) -> Any:
    job = fake.get_job(command.tenant_id, command.job_id)
    if job is None or not fake._agent_can_claim(job):
        return None
    live = job.state is JobState.LEASED and job.lease_until > command.now
    return None if live else fake._lease_job(job, command)


def _renew_by_reported_clock(fake: Any, command: Any) -> Any:
    renewed = _BASE.renew_job_lease(fake, command)
    lease_until = command.now + (renewed.lease_until - fake.clock.now())
    fake.jobs[(renewed.tenant_id, renewed.job_id)] = renewed.model_copy(
        update={"lease_until": lease_until}
    )
    return fake.jobs[(renewed.tenant_id, renewed.job_id)]


def _job_lease_without(rule: str) -> Callable[[Any, Any, Any], None]:
    def mutated(fake: Any, job: Any, command: Any) -> None:
        if rule != "fence" and job.fencing_token != command.fencing_token:
            raise FenceRejected(ErrorCode.JOB_FENCE_REJECTED)
        if rule != "owner" and job.lease_owner != command.owner:
            raise LeaseLost(ErrorCode.JOB_OWNER_LOST)
        if rule != "expiry" and job.lease_until <= fake.clock.now():
            raise LeaseLost(ErrorCode.JOB_LEASE_EXPIRED)

    return mutated


def _skip(fake: Any, *_: Any) -> None:
    return None


def _complete_without_manifest(fake: Any, command: Any, event: Any) -> Any:
    completed = _BASE.complete_job(fake, command, event)
    fake.raw_records.remove(command.manifest)
    return completed


def _final_job_failure_stays_retryable(fake: Any, command: Any, event: Any) -> Any:
    return _BASE.fail_job(fake, command.model_copy(update={"retryable": True}), event)


def _commit_drops_outputs(fake: Any, command: Any, event: Any) -> Any:
    committed = _BASE.commit_run_unit(fake, command, event).model_copy(
        update={"output_manifests": ()}
    )
    fake.units[(committed.tenant_id, committed.run_id, committed.unit_id)] = committed
    return committed


def _unit_lease_without(rule: str) -> Callable[[Any, Any, Any], None]:
    def mutated(fake: Any, unit: Any, command: Any) -> None:
        if rule != "fence" and unit.fencing_token != command.fencing_token:
            raise FenceRejected(ErrorCode.UNIT_FENCE_REJECTED)
        if rule != "dispatch" and unit.dispatch_id != command.dispatch_id:
            raise FenceRejected(ErrorCode.UNIT_DISPATCH_REJECTED)
        if rule != "owner" and unit.lease_owner != command.owner:
            raise LeaseLost(ErrorCode.UNIT_OWNER_LOST)
        if rule != "expiry" and unit.lease_until <= fake.clock.now():
            raise LeaseLost(ErrorCode.UNIT_LEASE_EXPIRED)

    return mutated


def _dispatch_without(rule: str) -> Callable[[Any, Any, Any], None]:
    def mutated(fake: Any, dispatch: Any, command: Any) -> None:
        if rule != "fence" and dispatch.dispatch_id != command.dispatch_id:
            raise FenceRejected(ErrorCode.DISPATCH_FENCE_REJECTED)
        if rule != "terminal" and dispatch.state.value == "TERMINAL":
            raise LeaseLost(ErrorCode.DISPATCH_TERMINAL)
        started = rule != "start_claim" and dispatch.start_claim is not None
        expired = dispatch.lease_until <= fake.clock.now() and not started
        if rule != "expiry" and expired:
            raise LeaseLost(ErrorCode.DISPATCH_EXPIRED)

    return mutated


def _retryable_unit_failure_is_final(fake: Any, run: Any, unit: Any, retryable: bool) -> Any:
    state = _BASE._failed_state(fake, run, unit, retryable)
    return UnitState.FAILED_FINAL if state is UnitState.FAILED_RETRYABLE else state


def _single_commit_attempt(claims: Any, actions: Any, token: str) -> None:
    claims._store.transact(actions, token)


def _timeout_is_fatal(error: Exception) -> bool:
    timeout = isinstance(error, (ConnectionClosedError, ReadTimeoutError))
    return not timeout and _RETRYABLE(error)


def _conflict_is_fatal(error: Exception) -> bool:
    return not isinstance(error, Conflict) and _RETRYABLE(error)


def _blind_to(operation: str, retryable: Callable[[Exception], bool]) -> Callable[..., Any]:
    def mutated(claims: Any, command: Any, event: Any) -> Any:
        method = getattr(dynamodb_claims.ClaimTransactions, operation)
        with patch.object(dynamodb_claims, "_is_retryable", retryable):
            return method(claims, command, event)

    return mutated


def _job_never_applied(claims: Any, written: Any, event: Any) -> bool:
    return not isinstance(written, Job) and _APPLIED(claims, written, event)


def _unit_never_applied(claims: Any, written: Any, event: Any) -> bool:
    return not isinstance(written, RunUnit) and _APPLIED(claims, written, event)


def _any_job_outcome_applied(claims: Any, written: Any, event: Any) -> bool:
    return isinstance(written, Job) or _APPLIED(claims, written, event)


def _any_unit_outcome_applied(claims: Any, written: Any, event: Any) -> bool:
    return isinstance(written, RunUnit) or _APPLIED(claims, written, event)


def _any_completion_applied(claims: Any, *_: Any) -> bool:
    return True


def _completion_by_event_only(claims: Any, command: Any, event: Any, updated: Any) -> bool:
    return claims._store.event_replayed(event)


def _job_by_event_only(claims: Any, written: Any, event: Any) -> bool:
    if isinstance(written, Job):
        return claims._store.event_replayed(event)
    return _APPLIED(claims, written, event)


def _unit_by_event_only(claims: Any, written: Any, event: Any) -> bool:
    if isinstance(written, RunUnit):
        return claims._store.event_replayed(event)
    return _APPLIED(claims, written, event)


def _absent_marker_moves_head(
    store: Any, job: Any, expected_head: str | None, marker_present: bool | None
) -> Any:
    # Audit mutant C6: "marker_present is not True" became "marker_present is None".
    moved = True if marker_present is False else marker_present
    return _LATEST_JOB_ACTION(store, job, expected_head, moved)


def _every_dispatch_is_live(dispatch: Any) -> bool:
    return True


def _never_replayed(claims: Any, *_: Any) -> bool:
    return False


MUTANTS: Final[dict[str, Mutant]] = {
    "claim_job_exige_agente_ativo": Mutant("memory", "_agent_can_claim", _revoked_agent_claims),
    "claim_job_concede_lease_com_novo_fence": Mutant(
        "memory", "_lease_job", _lease_by_reported_clock
    ),
    "claim_job_nao_toma_lease_vivo": Mutant("memory", "claim_job", _claim_by_reported_clock),
    "claim_job_limpa_erro_da_tentativa_anterior": Mutant(
        "memory", "_lease_job", _lease_keeps("error_code")
    ),
    "renovacao_de_job_usa_relogio_autoritativo": Mutant(
        "memory", "renew_job_lease", _renew_by_reported_clock
    ),
    "fence_antigo_do_job_e_recusado": Mutant(
        "memory", "_check_job_lease", _job_lease_without("fence")
    ),
    "dono_divergente_do_job_perde_o_lease": Mutant(
        "memory", "_check_job_lease", _job_lease_without("owner")
    ),
    "lease_expirado_do_job_recusa_operacoes": Mutant(
        "memory", "_check_job_lease", _job_lease_without("expiry")
    ),
    "agente_revogado_perde_o_lease_do_job": Mutant("memory", "_check_job_agent", _skip),
    "conclusao_grava_job_manifesto_e_evento": Mutant(
        "memory", "complete_job", _complete_without_manifest
    ),
    "conclusao_recusa_manifesto_de_outra_identidade": Mutant(
        "memory", "_check_manifest_identity", _skip
    ),
    "full_antigo_sem_marcador_nao_regride_a_cabeca": Mutant(
        "module", "latest_job_action", _absent_marker_moves_head
    ),
    "conclusao_reconhece_transacao_ja_aplicada": Mutant(
        "claims", "complete_job", _blind_to("complete_job", _conflict_is_fatal)
    ),
    "conclusao_reconhece_resposta_perdida": Mutant(
        "claims", "complete_job", _blind_to("complete_job", _timeout_is_fatal)
    ),
    "falha_de_job_reconhece_escrita_ja_aplicada": Mutant("claims", "_applied", _job_never_applied),
    "falha_de_unidade_reconhece_escrita_ja_aplicada": Mutant(
        "claims", "_applied", _unit_never_applied
    ),
    "falha_de_job_distingue_retentavel_de_final": Mutant(
        "memory", "fail_job", _final_job_failure_stays_retryable
    ),
    "commit_grava_saidas_e_evento": Mutant("memory", "commit_run_unit", _commit_drops_outputs),
    "fence_divergente_da_unidade_e_recusado": Mutant(
        "memory", "_check_unit_lease", _unit_lease_without("fence")
    ),
    "dono_divergente_da_unidade_perde_o_lease": Mutant(
        "memory", "_check_unit_lease", _unit_lease_without("owner")
    ),
    "unidade_de_dispatch_anterior_e_recusada": Mutant(
        "memory", "_check_unit_lease", _unit_lease_without("dispatch")
    ),
    "dispatch_divergente_e_recusado": Mutant(
        "memory", "_check_dispatch", _dispatch_without("fence")
    ),
    "lease_expirado_da_unidade_recusa_operacoes": Mutant(
        "memory", "_check_unit_lease", _unit_lease_without("expiry")
    ),
    "dispatch_expirado_recusa_operacoes": Mutant(
        "memory", "_check_dispatch", _dispatch_without("expiry")
    ),
    "dispatch_iniciado_sobrevive_ao_prazo_da_reserva": Mutant(
        "memory", "_check_dispatch", _dispatch_without("start_claim")
    ),
    "dispatch_terminal_recusa_operacoes": Mutant(
        "memory", "_check_dispatch", _dispatch_without("terminal")
    ),
    "claim_de_unidade_recusa_dispatch_terminal": Mutant(
        "module", "dispatch_is_live", _every_dispatch_is_live
    ),
    "run_fora_de_processamento_recusa_operacoes": Mutant("memory", "_check_run", _skip),
    "falha_de_unidade_distingue_retentavel_de_final": Mutant(
        "memory", "_failed_state", _retryable_unit_failure_is_final
    ),
    "falha_opcional_degrada_e_registra_fonte_ausente": Mutant(
        "memory", "_record_missing_source", _skip
    ),
    "commit_repete_apos_transacao_em_progresso": Mutant(
        "claims", "_commit_with_retry", _single_commit_attempt
    ),
    "commit_reconhece_resposta_perdida": Mutant(
        "claims", "commit_run_unit", _blind_to("commit_run_unit", _timeout_is_fatal)
    ),
    "commit_reconhece_transacao_ja_aplicada": Mutant("claims", "_commit_replayed", _never_replayed),
}

RACE_MUTANTS: Final[dict[str, tuple[Mutant, ...]]] = {
    "conclusao_recusa_desfecho_de_outro": (
        Mutant("claims", "_complete_job_replay", _any_completion_applied),
        Mutant("claims", "_complete_job_replay", _completion_by_event_only),
    ),
    "falha_de_job_recusa_desfecho_de_outro": (
        Mutant("claims", "_applied", _any_job_outcome_applied),
        Mutant("claims", "_applied", _job_by_event_only),
    ),
    "falha_de_unidade_recusa_desfecho_de_outro": (
        Mutant("claims", "_applied", _any_unit_outcome_applied),
        Mutant("claims", "_applied", _unit_by_event_only),
    ),
}
