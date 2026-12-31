"""Compensação do início: onda concluída, bind já gravado e execução a parar."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, cast

import pytest

from cnes_domain.control_plane.dispatch_start import DispatchStartClaim
from cnes_domain.control_plane.entities import RunDispatch
from cnes_domain.control_plane.enums import DispatchState, RunState, RunUnitState
from cnes_domain.environment_gate.ports import UnitAdmission
from cnes_domain.execution.ports import CancelRunExecution
from cnes_domain.kernel.types import TenantId
from cnes_domain.orchestration.dispatch_compensation import (
    FailedStart,
    compensate_failed_start,
    completed_before_bind,
)
from cnes_domain.orchestration.dispatch_start import StartAdmission

if TYPE_CHECKING:
    from cnes_domain.control_plane.commands import FinishRunDispatch
    from cnes_domain.execution.ports import ProcessorExecutorPort
    from cnes_domain.ports.control_plane import ControlPlanePort

_NOW = datetime(2026, 12, 27, 12, tzinfo=UTC)
_TENANT = TenantId("tenant")
_REF = "execution-1"
_UNITS = ("unit-a", "unit-b")
_CLAIM = DispatchStartClaim(
    dispatch_id="0123456789abcdef",
    generation=1,
    permit_token=7,
    fence_version=3,
    request_sha256="a" * 64,
    promotion_id="r1",
)
_DISPATCH = RunDispatch(
    tenant_id=_TENANT,
    run_id="run",
    wave_id="fedcba9876543210",
    dispatch_id=_CLAIM.dispatch_id,
    generation=1,
    unit_ids=_UNITS,
    state=DispatchState.STARTING,
    lease_until=_NOW + timedelta(minutes=5),
    start_claim=_CLAIM,
)
_ATTEMPT = StartAdmission(UnitAdmission("prod", 7, 3, "r1"), _NOW, 300)
_BIND = _ATTEMPT.bind(_DISPATCH, _REF, _CLAIM)
_FINISH = _ATTEMPT.cancel(_DISPATCH, _CLAIM)
_CANCEL = CancelRunExecution(tenant_id=_TENANT, run_id="run", execution_ref=_REF)


def _with(dispatch: RunDispatch, **changes: object) -> RunDispatch:
    return dispatch.model_copy(update=changes)


_BOUND = _with(_DISPATCH, state=DispatchState.STARTED, execution_ref=_REF)


def _unit(unit_id: str, state: RunUnitState, dispatch_id: str = _CLAIM.dispatch_id) -> Any:
    return SimpleNamespace(unit_id=unit_id, state=state, dispatch_id=dispatch_id)


_DONE = (
    _unit("unit-a", RunUnitState.SUCCEEDED),
    _unit("unit-b", RunUnitState.FAILED_FINAL),
    _unit("unit-c", RunUnitState.PENDING, "outro-dispatch"),
)
_OPEN = (_DONE[0], _unit("unit-b", RunUnitState.LEASED))


@dataclass
class _ControlPlane:
    run_state: RunState | None = RunState.PROCESSING
    dispatch: RunDispatch | None = _DISPATCH
    units: tuple[Any, ...] = _DONE
    calls: list[object] = field(default_factory=list[object])

    def get_run(self, tenant_id: str, run_id: str) -> object | None:
        assert (tenant_id, run_id) == (_TENANT, "run")
        return None if self.run_state is None else SimpleNamespace(state=self.run_state)

    def get_run_dispatch(self, tenant_id: str, run_id: str) -> RunDispatch | None:
        assert (tenant_id, run_id) == (_TENANT, "run")
        return self.dispatch

    def list_run_units(self, tenant_id: str, run_id: str) -> tuple[Any, ...]:
        assert (tenant_id, run_id) == (_TENANT, "run")
        return self.units

    def finish_run_dispatch(self, command: FinishRunDispatch) -> None:
        self.calls.append(command)

    def cancel(self, request: CancelRunExecution) -> None:
        self.calls.append(request)


def _completed(plane: _ControlPlane, unit_ids: tuple[str, ...] = _UNITS) -> bool:
    return completed_before_bind(cast("ControlPlanePort", plane), _BIND, unit_ids)


def _compensate(plane: _ControlPlane, bound: RunDispatch | None = None) -> list[object]:
    failure = FailedStart(_DISPATCH, _BIND, _FINISH, bound)
    compensate_failed_start(
        cast("ControlPlanePort", plane), cast("ProcessorExecutorPort", plane), failure
    )
    return plane.calls


@pytest.mark.parametrize(
    "run_state",
    [
        RunState.PUBLISHING,
        RunState.PUBLISHED,
        RunState.PUBLISHED_DEGRADED,
        RunState.FAILED,
        RunState.CANCELED,
    ],
)
@pytest.mark.parametrize(
    "dispatch", [_with(_DISPATCH, state=DispatchState.RESERVED), _DISPATCH, _BOUND]
)
def test_onda_terminada_com_run_fora_de_processing_conta_como_concluida(
    run_state: RunState, dispatch: RunDispatch
) -> None:
    assert _completed(_ControlPlane(run_state, dispatch))


@pytest.mark.parametrize(
    "plane",
    [
        _ControlPlane(None),
        _ControlPlane(RunState.PROCESSING),
        _ControlPlane(RunState.CANCEL_REQUESTED),
        _ControlPlane(RunState.FAILED, None),
        _ControlPlane(RunState.FAILED, _with(_DISPATCH, dispatch_id="f" * 16)),
        _ControlPlane(RunState.FAILED, _with(_DISPATCH, state=DispatchState.TERMINAL)),
        _ControlPlane(RunState.FAILED, _with(_DISPATCH, unit_ids=("unit-a",))),
        _ControlPlane(RunState.FAILED, _with(_DISPATCH, start_claim=None)),
        _ControlPlane(RunState.FAILED, _with(_BOUND, execution_ref="execution-2")),
        _ControlPlane(RunState.FAILED, units=_DONE[:1]),
        _ControlPlane(
            RunState.FAILED, units=(_DONE[0], _unit("unit-b", RunUnitState.FAILED_RETRYABLE))
        ),
    ],
    ids=[
        "run_ausente",
        "run_em_processing",
        "run_em_cancelamento",
        "dispatch_ausente",
        "outro_dispatch",
        "dispatch_terminal",
        "outras_units",
        "outro_claim",
        "outra_execucao",
        "unit_faltando",
        "unit_em_aberto",
    ],
)
def test_sem_prova_da_onda_terminada_nao_conta_como_concluida(plane: _ControlPlane) -> None:
    assert not _completed(plane)


def test_onda_vazia_nao_conta_como_concluida() -> None:
    plane = _ControlPlane(RunState.FAILED, _with(_DISPATCH, unit_ids=()), ())

    assert not _completed(plane, ())


@pytest.mark.parametrize("bound", [None, _BOUND])
def test_onda_concluida_nao_e_compensada(bound: RunDispatch | None) -> None:
    assert _compensate(_ControlPlane(RunState.FAILED, _BOUND), bound) == []


def test_onda_intermediaria_terminada_e_vinculada_nao_e_compensada() -> None:
    assert _compensate(_ControlPlane(RunState.PROCESSING, _BOUND), _BOUND) == []


def test_onda_intermediaria_terminada_sem_bind_e_compensada() -> None:
    assert _compensate(_ControlPlane(RunState.PROCESSING, _DISPATCH)) == [_CANCEL, _FINISH]


@pytest.mark.parametrize("run_state", [None, RunState.CANCEL_REQUESTED])
def test_run_ausente_ou_em_cancelamento_compensa_mesmo_com_onda_terminada(
    run_state: RunState | None,
) -> None:
    assert _compensate(_ControlPlane(run_state, _BOUND), _BOUND) == [_CANCEL, _FINISH]


def test_resposta_perdida_do_bind_preserva_a_propria_execucao() -> None:
    assert _compensate(_ControlPlane(dispatch=_BOUND, units=_OPEN)) == []


def test_dispatch_ligado_a_outra_execucao_cancela_so_a_execucao_nova() -> None:
    plane = _ControlPlane(dispatch=_with(_BOUND, execution_ref="execution-2"), units=_OPEN)

    assert _compensate(plane) == [_CANCEL]


@pytest.mark.parametrize(
    ("stored", "bound"),
    [
        (None, None),
        (_DISPATCH, None),
        (_with(_BOUND, dispatch_id="f" * 16), None),
        (_BOUND, _BOUND),
    ],
    ids=["dispatch_ausente", "sem_bind", "outro_dispatch", "falha_depois_do_bind"],
)
def test_inicio_sem_registro_para_a_execucao_e_depois_fecha_o_dispatch(
    stored: RunDispatch | None, bound: RunDispatch | None, caplog: pytest.LogCaptureFixture
) -> None:
    assert _compensate(_ControlPlane(dispatch=stored, units=_OPEN), bound) == [_CANCEL, _FINISH]
    assert caplog.messages == [
        f"dispatch_start_compensated tenant_id=tenant run_id=run dispatch_id={_CLAIM.dispatch_id}"
    ]
