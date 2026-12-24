"""Início do dispatch: claim, envio ao executor e bind."""

from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, cast

import pytest

from cnes_domain.control_plane.commands import ClaimRunDispatchStart
from cnes_domain.control_plane.dispatch_start import DispatchStartClaim, request_sha256
from cnes_domain.control_plane.entities import RunDispatch
from cnes_domain.control_plane.enums import DispatchOutcome, DispatchState
from cnes_domain.control_plane.errors import Conflict, ControlPlaneErrorCode
from cnes_domain.environment_gate.ports import DeferralReason, DispatchDeferred, UnitAdmission
from cnes_domain.execution.ports import StartRunExecution
from cnes_domain.kernel.types import TenantId
from cnes_domain.orchestration.dispatch_start import (
    StartAdmission,
    bind_started_dispatch,
    claim_dispatch_start,
    execute_dispatch_start,
)

if TYPE_CHECKING:
    from cnes_domain.control_plane.commands import BindRunDispatch
    from cnes_domain.execution.ports import ProcessorExecutorPort
    from cnes_domain.ports.control_plane import ControlPlanePort

NOW = datetime(2026, 11, 9, 12, tzinfo=UTC)


def _claim() -> DispatchStartClaim:
    return DispatchStartClaim(
        dispatch_id="0123456789abcdef",
        generation=1,
        permit_token=7,
        fence_version=3,
        request_sha256="a" * 64,
        promotion_id="r1",
    )


def _dispatch() -> RunDispatch:
    return RunDispatch(
        tenant_id=TenantId("tenant"),
        run_id="run",
        wave_id="fedcba9876543210",
        dispatch_id=_claim().dispatch_id,
        generation=1,
        unit_ids=("unit",),
        state=DispatchState.RESERVED,
        lease_until=NOW + timedelta(minutes=5),
    )


def _request() -> StartRunExecution:
    dispatch = _dispatch()
    return StartRunExecution(
        tenant_id=dispatch.tenant_id,
        run_id=dispatch.run_id,
        wave_id=dispatch.wave_id,
        dispatch_id=dispatch.dispatch_id,
        unit_ids=dispatch.unit_ids,
        max_concurrency=1,
    )


class _StartBoundary:
    def __init__(self, accepted: bool) -> None:
        self.accepted = accepted
        self.commands: list[ClaimRunDispatchStart] = []

    def claim_run_dispatch_start(self, command: ClaimRunDispatchStart) -> RunDispatch | None:
        self.commands.append(command)
        return _dispatch() if self.accepted else None


@pytest.mark.parametrize("accepted", [False, True])
def test_claim_transmite_identidade_permit_e_relogio_e_respeita_cas(accepted: bool) -> None:
    boundary = _StartBoundary(accepted)
    attempt = StartAdmission(UnitAdmission("prod", 7, 3, "r1"), NOW, 300)
    result = claim_dispatch_start(
        cast("ControlPlanePort", boundary), _dispatch(), _request(), attempt
    )
    assert len(boundary.commands) == 1
    command = boundary.commands[0]
    assert (command.tenant_id, command.run_id, command.dispatch_id) == (
        "tenant",
        "run",
        _claim().dispatch_id,
    )
    assert (command.now, command.lease_seconds, command.environment) == (NOW, 300, "prod")
    assert (
        command.claim.permit_token,
        command.claim.fence_version,
        command.claim.promotion_id,
    ) == (
        7,
        3,
        "r1",
    )
    assert command.claim.request_sha256 == request_sha256(_request())
    expected = command.claim if accepted else DispatchDeferred(DeferralReason.PERMIT_HELD)
    assert result == expected


def test_admissao_sem_gate_nao_reivindica_start() -> None:
    boundary = _StartBoundary(True)
    result = claim_dispatch_start(
        cast("ControlPlanePort", boundary),
        _dispatch(),
        _request(),
        StartAdmission(UnitAdmission(None, None), NOW, 300),
    )
    assert result is None
    assert boundary.commands == []


def test_admissao_compoe_bind_e_cancelamento_com_o_mesmo_claim_e_relogio() -> None:
    attempt = StartAdmission(UnitAdmission("prod", 7), NOW, 300)
    bind = attempt.bind(_dispatch(), "execution-1", _claim())
    cancel = attempt.cancel(_dispatch(), _claim())
    assert bind.claim == cancel.claim == _claim()
    assert bind.dispatch_id == cancel.dispatch_id == _dispatch().dispatch_id
    assert bind.now == cancel.finished_at == NOW
    assert bind.lease_seconds == 300
    assert bind.execution_ref == "execution-1"
    assert cancel.outcome is DispatchOutcome.CANCELED
    assert (cancel.tenant_id, cancel.run_id) == ("tenant", "run")


class _Executor:
    def __init__(self) -> None:
        self.sent: list[tuple[StartRunExecution, DispatchStartClaim | None]] = []

    def start(self, request: StartRunExecution) -> str:
        self.sent.append((request, None))
        return "legacy-execution"


class _ClaimExecutor(_Executor):
    def start_with_claim(self, request: StartRunExecution, claim: DispatchStartClaim) -> str:
        self.sent.append((request, claim))
        return "claimed-execution"


@pytest.mark.parametrize(
    ("executor_type", "claim", "ref", "sent_claim"),
    [
        (_Executor, None, "legacy-execution", None),
        (_Executor, _claim(), "legacy-execution", None),
        (_ClaimExecutor, None, "legacy-execution", None),
        (_ClaimExecutor, _claim(), "claimed-execution", _claim()),
    ],
)
def test_executor_recebe_claim_quando_suportado(executor_type, claim, ref, sent_claim) -> None:
    executor = executor_type()
    request = _request()
    assert execute_dispatch_start(cast("ProcessorExecutorPort", executor), request, claim) == ref
    assert executor.sent == [(request, sent_claim)]


class _RacingBind:
    def __init__(self, *errors: ControlPlaneErrorCode) -> None:
        self.errors = list(errors)
        self.commands: list[object] = []

    def bind_run_dispatch(self, command: object) -> str:
        self.commands.append(command)
        if self.errors:
            raise Conflict(self.errors.pop(0))
        return "bound"


def _bind(control_plane: _RacingBind) -> object:
    return bind_started_dispatch(
        cast("ControlPlanePort", control_plane), cast("BindRunDispatch", "command")
    )


@pytest.mark.parametrize("lost", [0, 1, 4])
def test_bind_repete_o_mesmo_comando_quando_perde_a_corrida(lost: int) -> None:
    control_plane = _RacingBind(*[ControlPlaneErrorCode.TRANSACTION_CONFLICT] * lost)

    assert _bind(control_plane) == "bound"
    assert control_plane.commands == ["command"] * (lost + 1)


def test_bind_desiste_apos_cinco_corridas_perdidas() -> None:
    control_plane = _RacingBind(*[ControlPlaneErrorCode.TRANSACTION_CONFLICT] * 9)

    with pytest.raises(Conflict, match="transaction_conflict"):
        _bind(control_plane)
    assert len(control_plane.commands) == 5


def test_bind_recusado_nao_e_repetido() -> None:
    control_plane = _RacingBind(ControlPlaneErrorCode.RUN_NOT_PROCESSING)

    with pytest.raises(Conflict, match="run_not_processing"):
        _bind(control_plane)
    assert len(control_plane.commands) == 1
