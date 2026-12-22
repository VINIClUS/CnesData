"""Casos do contrato de claims para unidades: fences, dispatch, commit, falha e transporte."""

from __future__ import annotations

from datetime import timedelta
from typing import TYPE_CHECKING, Any, Final

from cnes_domain.control_plane.commands import (
    BindRunDispatch,
    ClaimRunDispatchStart,
    FailRunUnit,
    FinishRunDispatch,
)
from cnes_domain.control_plane.dispatch_start import DispatchStartClaim
from cnes_domain.control_plane.entities import RunDependency
from cnes_domain.control_plane.enums import DispatchOutcome, RunState, RunUnitState
from cnes_domain.control_plane.errors import ControlPlaneErrorCode as ErrorCode
from cnes_domain.control_plane.errors import FenceRejected, LeaseLost
from packages.cnes_infra.tests.contracts.claim_case import (
    EXPIRED,
    ClaimCase,
    outbox,
    rejects,
)
from packages.cnes_infra.tests.contracts.clock import (
    _TENANT,
    _WAVE_B,
    _claim_unit,
    _claim_unit_command,
    _commit_command,
    _event,
    _prepare_unit,
    _put_units,
    _reserve,
    _run,
    _unit,
)

if TYPE_CHECKING:
    from cnes_domain.control_plane.entities import Run
    from cnes_domain.control_plane.errors import Conflict
    from packages.cnes_infra.tests.contracts.claim_case import ClaimFaults
    from packages.cnes_infra.tests.contracts.clock import MutableClock

_OPTIONAL: Final = (RunDependency(source_type="CNES", file_subtype="ST", required=False),)


def leased_unit(adapter: Any, clock: MutableClock, run: Run | None = None) -> tuple[Any, Any]:
    """Returns: Dispatch reservado e unit-a reivindicada por worker-a."""
    adapter.put_run(run or _run("run-a"))
    _put_units(adapter, (_unit("unit-a"),))
    dispatch = _reserve(adapter, clock)
    claimed = _claim_unit(adapter, clock, dispatch.dispatch_id, "worker-a")
    assert claimed is not None
    return dispatch, claimed


def fail_unit_command(lease: tuple[str, str, int], retryable: bool = True) -> FailRunUnit:
    """Returns: Falha da unit-a pelo lease (dispatch, dono, fence)."""
    dispatch_id, owner, fence = lease
    error_code = "retry" if retryable else "permanent"
    return FailRunUnit(
        tenant_id=_TENANT,
        run_id="run-a",
        unit_id="unit-a",
        dispatch_id=dispatch_id,
        owner=owner,
        fencing_token=fence,
        error_code=error_code,
        retryable=retryable,
    )


def _start_command(dispatch: Any, clock: MutableClock) -> ClaimRunDispatchStart:
    claim = DispatchStartClaim(
        dispatch_id=dispatch.dispatch_id,
        generation=dispatch.generation,
        permit_token=1,
        fence_version=0,
        request_sha256="a" * 64,
    )
    return ClaimRunDispatchStart(
        tenant_id=_TENANT,
        run_id="run-a",
        dispatch_id=dispatch.dispatch_id,
        claim=claim,
        now=clock.now(),
        lease_seconds=60,
    )


def _unit_view(adapter: Any) -> tuple[Any, ...]:
    return (
        adapter.list_run_units(_TENANT, "run-a"),
        adapter.get_run(_TENANT, "run-a"),
        outbox(adapter),
    )


def _unit_rejections(
    adapter: Any, lease: tuple[str, str, int], error: tuple[type[Conflict], ErrorCode]
) -> None:
    commit = _commit_command(*lease)
    actions = (
        lambda: adapter.commit_run_unit(commit, _event("rejected-commit")),
        lambda: adapter.fail_run_unit(fail_unit_command(lease), _event("rejected-fail")),
    )
    for action in actions:
        before = _unit_view(adapter)
        rejects(*error, action)
        assert _unit_view(adapter) == before


def _commit_grava_saidas_e_evento(adapter: Any, clock: MutableClock, _: ClaimFaults) -> None:
    dispatch, claimed = leased_unit(adapter, clock)
    command = _commit_command(dispatch.dispatch_id, "worker-a", claimed.fencing_token)
    event = _event("unit-committed")
    committed = adapter.commit_run_unit(command, event)
    expected = claimed.model_copy(
        update={
            "state": RunUnitState.SUCCEEDED,
            "output_manifests": command.output_manifests,
            "lease_owner": None,
            "lease_until": None,
        }
    )
    assert committed == expected
    units, run, events = _unit_view(adapter)
    assert (units, run, events.count(event)) == ((expected,), _run("run-a"), 1)


def _fence_divergente_da_unidade_e_recusado(
    adapter: Any, clock: MutableClock, _: ClaimFaults
) -> None:
    dispatch, claimed = leased_unit(adapter, clock)
    lease = (dispatch.dispatch_id, "worker-a", claimed.fencing_token + 1)
    _unit_rejections(adapter, lease, (FenceRejected, ErrorCode.UNIT_FENCE_REJECTED))


def _dono_divergente_da_unidade_perde_o_lease(
    adapter: Any, clock: MutableClock, _: ClaimFaults
) -> None:
    dispatch, claimed = leased_unit(adapter, clock)
    lease = (dispatch.dispatch_id, "other", claimed.fencing_token)
    _unit_rejections(adapter, lease, (LeaseLost, ErrorCode.UNIT_OWNER_LOST))


def _unidade_de_dispatch_anterior_e_recusada(
    adapter: Any, clock: MutableClock, _: ClaimFaults
) -> None:
    _, claimed = leased_unit(adapter, clock)
    clock.advance(EXPIRED)
    replacement = _reserve(adapter, clock, _WAVE_B)
    lease = (replacement.dispatch_id, "worker-a", claimed.fencing_token)
    _unit_rejections(adapter, lease, (FenceRejected, ErrorCode.UNIT_DISPATCH_REJECTED))


def _dispatch_divergente_e_recusado(adapter: Any, clock: MutableClock, _: ClaimFaults) -> None:
    _, claimed = leased_unit(adapter, clock)
    lease = (_WAVE_B, "worker-a", claimed.fencing_token)
    _unit_rejections(adapter, lease, (FenceRejected, ErrorCode.DISPATCH_FENCE_REJECTED))


def _lease_expirado_da_unidade_recusa_operacoes(
    adapter: Any, clock: MutableClock, _: ClaimFaults
) -> None:
    dispatch, claimed = leased_unit(adapter, clock)
    clock.advance(timedelta(seconds=10))
    adapter.bind_run_dispatch(
        BindRunDispatch(
            tenant_id=_TENANT,
            run_id="run-a",
            dispatch_id=dispatch.dispatch_id,
            execution_ref="exec-a",
            now=clock.now(),
            lease_seconds=60,
        )
    )
    clock.advance(timedelta(seconds=21))
    lease = (dispatch.dispatch_id, "worker-a", claimed.fencing_token)
    _unit_rejections(adapter, lease, (LeaseLost, ErrorCode.UNIT_LEASE_EXPIRED))


def _dispatch_expirado_recusa_operacoes(adapter: Any, clock: MutableClock, _: ClaimFaults) -> None:
    dispatch, claimed = leased_unit(adapter, clock)
    clock.advance(EXPIRED)
    lease = (dispatch.dispatch_id, "worker-a", claimed.fencing_token)
    _unit_rejections(adapter, lease, (LeaseLost, ErrorCode.DISPATCH_EXPIRED))


def _dispatch_iniciado_sobrevive_ao_prazo_da_reserva(
    adapter: Any, clock: MutableClock, faults: ClaimFaults
) -> None:
    adapter.put_run(_run("run-a"))
    _put_units(adapter, (_unit("unit-a"),))
    dispatch = _reserve(adapter, clock)
    unit = _claim_unit_command(dispatch.dispatch_id, "worker-a", clock)
    claimed = adapter.claim_run_unit(unit.model_copy(update={"lease_seconds": 60}))
    start = _start_command(dispatch, clock)
    faults.hold_start_permit(start)
    assert adapter.claim_run_dispatch_start(start) is not None
    clock.advance(EXPIRED)
    command = _commit_command(dispatch.dispatch_id, "worker-a", claimed.fencing_token)
    committed = adapter.commit_run_unit(command, _event("unit-committed"))
    assert committed.state is RunUnitState.SUCCEEDED


def _dispatch_terminal_recusa_operacoes(adapter: Any, clock: MutableClock, _: ClaimFaults) -> None:
    dispatch, claimed = leased_unit(adapter, clock)
    adapter.finish_run_dispatch(
        FinishRunDispatch(
            tenant_id=_TENANT,
            run_id="run-a",
            dispatch_id=dispatch.dispatch_id,
            outcome=DispatchOutcome.FAILED,
            finished_at=clock.now(),
        )
    )
    lease = (dispatch.dispatch_id, "worker-a", claimed.fencing_token)
    _unit_rejections(adapter, lease, (LeaseLost, ErrorCode.DISPATCH_TERMINAL))


def _claim_de_unidade_recusa_dispatch_terminal(
    adapter: Any, clock: MutableClock, _: ClaimFaults
) -> None:
    adapter.put_run(_run("run-a"))
    _put_units(adapter, (_unit("unit-a"),))
    dispatch = _reserve(adapter, clock)
    finished = adapter.finish_run_dispatch(
        FinishRunDispatch(
            tenant_id=_TENANT,
            run_id="run-a",
            dispatch_id=dispatch.dispatch_id,
            outcome=DispatchOutcome.FAILED,
            finished_at=clock.now(),
        )
    )
    assert finished.lease_until > clock.now()
    before = _unit_view(adapter)
    assert _claim_unit(adapter, clock, dispatch.dispatch_id, "worker-a") is None
    assert _unit_view(adapter) == before


def _run_fora_de_processamento_recusa_operacoes(
    adapter: Any, clock: MutableClock, _: ClaimFaults
) -> None:
    dispatch, claimed = leased_unit(adapter, clock)
    adapter.put_run(_run("run-a", RunState.PUBLISHING))
    lease = (dispatch.dispatch_id, "worker-a", claimed.fencing_token)
    _unit_rejections(adapter, lease, (LeaseLost, ErrorCode.RUN_NOT_PROCESSING))


def _falha_de_unidade_distingue_retentavel_de_final(
    adapter: Any, clock: MutableClock, _: ClaimFaults
) -> None:
    dispatch, claimed = leased_unit(adapter, clock)
    lease = (dispatch.dispatch_id, "worker-a", claimed.fencing_token)
    failed = adapter.fail_run_unit(fail_unit_command(lease), _event("unit-retryable"))
    assert failed == claimed.model_copy(
        update={
            "state": RunUnitState.FAILED_RETRYABLE,
            "error_code": "retry",
            "lease_owner": None,
            "lease_until": None,
        }
    )
    retried = _claim_unit(adapter, clock, dispatch.dispatch_id, "worker-b")
    assert retried is not None
    final_lease = (dispatch.dispatch_id, "worker-b", retried.fencing_token)
    final = adapter.fail_run_unit(fail_unit_command(final_lease, False), _event("unit-final"))
    assert (final.state, final.error_code, final.lease_owner) == (
        RunUnitState.FAILED_FINAL,
        "permanent",
        None,
    )
    assert _unit_view(adapter)[:2] == ((final,), _run("run-a"))
    events = outbox(adapter)
    assert (events.count(_event("unit-retryable")), events.count(_event("unit-final"))) == (1, 1)


def _falha_opcional_degrada_e_registra_fonte_ausente(
    adapter: Any, clock: MutableClock, _: ClaimFaults
) -> None:
    run = _run("run-a", dependencies=_OPTIONAL).model_copy(
        update={"missing_sources": ("SIHD/AIH",)}
    )
    dispatch, claimed = leased_unit(adapter, clock, run)
    lease = (dispatch.dispatch_id, "worker-a", claimed.fencing_token)
    degraded = adapter.fail_run_unit(fail_unit_command(lease, False), _event("unit-degraded"))
    assert (degraded.state, degraded.error_code) == (RunUnitState.SUCCEEDED_DEGRADED, "permanent")
    expected_run = run.model_copy(update={"missing_sources": ("CNES/ST", "SIHD/AIH")})
    assert _unit_view(adapter)[:2] == ((degraded,), expected_run)


def _commit_exatamente_uma_vez(adapter: Any, clock: MutableClock, arm: Any) -> None:
    dispatch, claimed = leased_unit(adapter, clock)
    command = _commit_command(dispatch.dispatch_id, "worker-a", claimed.fencing_token)
    event = _event("unit-committed")
    arm()
    committed = adapter.commit_run_unit(command, event)
    assert committed.state is RunUnitState.SUCCEEDED
    assert adapter.list_run_units(_TENANT, "run-a") == (committed,)
    assert outbox(adapter).count(event) == 1


def _commit_repete_apos_transacao_em_progresso(
    adapter: Any, clock: MutableClock, faults: ClaimFaults
) -> None:
    _commit_exatamente_uma_vez(adapter, clock, faults.transaction_in_progress)


def _commit_reconhece_resposta_perdida(
    adapter: Any, clock: MutableClock, faults: ClaimFaults
) -> None:
    _commit_exatamente_uma_vez(adapter, clock, faults.lose_response)


def _commit_reconhece_transacao_ja_aplicada(
    adapter: Any, clock: MutableClock, faults: ClaimFaults
) -> None:
    _commit_exatamente_uma_vez(adapter, clock, faults.conflict_after_apply)


def _falha_de_unidade_reconhece_escrita_ja_aplicada(
    adapter: Any, clock: MutableClock, faults: ClaimFaults
) -> None:
    dispatch = _prepare_unit(adapter, clock, ("unit-a", "unit-b"))
    for unit_id, arm in (("unit-a", faults.lose_response), ("unit-b", faults.conflict_after_apply)):
        claim = _claim_unit_command(dispatch.dispatch_id, "worker-a", clock, unit_id)
        claimed = adapter.claim_run_unit(claim)
        lease = (dispatch.dispatch_id, "worker-a", claimed.fencing_token)
        command = fail_unit_command(lease, False).model_copy(update={"unit_id": unit_id})
        event = _event(f"failed-{unit_id}")
        arm()
        failed = adapter.fail_run_unit(command, event)
        assert failed in adapter.list_run_units(_TENANT, "run-a")
        assert (failed.lease_owner, outbox(adapter).count(event)) == (None, 1)


UNIT_CASES: Final = (
    ClaimCase("commit_grava_saidas_e_evento", _commit_grava_saidas_e_evento),
    ClaimCase("fence_divergente_da_unidade_e_recusado", _fence_divergente_da_unidade_e_recusado),
    ClaimCase(
        "dono_divergente_da_unidade_perde_o_lease", _dono_divergente_da_unidade_perde_o_lease
    ),
    ClaimCase("unidade_de_dispatch_anterior_e_recusada", _unidade_de_dispatch_anterior_e_recusada),
    ClaimCase("dispatch_divergente_e_recusado", _dispatch_divergente_e_recusado),
    ClaimCase(
        "lease_expirado_da_unidade_recusa_operacoes", _lease_expirado_da_unidade_recusa_operacoes
    ),
    ClaimCase("dispatch_expirado_recusa_operacoes", _dispatch_expirado_recusa_operacoes),
    ClaimCase(
        "dispatch_iniciado_sobrevive_ao_prazo_da_reserva",
        _dispatch_iniciado_sobrevive_ao_prazo_da_reserva,
    ),
    ClaimCase("dispatch_terminal_recusa_operacoes", _dispatch_terminal_recusa_operacoes),
    ClaimCase(
        "claim_de_unidade_recusa_dispatch_terminal", _claim_de_unidade_recusa_dispatch_terminal
    ),
    ClaimCase(
        "run_fora_de_processamento_recusa_operacoes", _run_fora_de_processamento_recusa_operacoes
    ),
    ClaimCase(
        "falha_de_unidade_distingue_retentavel_de_final",
        _falha_de_unidade_distingue_retentavel_de_final,
    ),
    ClaimCase(
        "falha_opcional_degrada_e_registra_fonte_ausente",
        _falha_opcional_degrada_e_registra_fonte_ausente,
    ),
    ClaimCase(
        "commit_repete_apos_transacao_em_progresso", _commit_repete_apos_transacao_em_progresso
    ),
    ClaimCase("commit_reconhece_resposta_perdida", _commit_reconhece_resposta_perdida),
    ClaimCase("commit_reconhece_transacao_ja_aplicada", _commit_reconhece_transacao_ja_aplicada),
    ClaimCase(
        "falha_de_unidade_reconhece_escrita_ja_aplicada",
        _falha_de_unidade_reconhece_escrita_ja_aplicada,
    ),
)
