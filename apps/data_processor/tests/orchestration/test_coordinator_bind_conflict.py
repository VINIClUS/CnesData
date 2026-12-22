"""Regressão do bind que perde a corrida para a degradação de uma unidade opcional."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from apps.data_processor.tests.orchestration.test_coordinator import (
    _RUN_ID,
    _TENANT,
    _full_manifests,
    _seed,
    _stored_dispatch,
)
from apps.data_processor.tests.orchestration.test_coordinator_late_binding import (
    _OPTIONAL,
    _Race,
    adapter,
    clock,
    executor,
    race,
    store,
)
from cnes_domain.control_plane.enums import DispatchState, RunState

if TYPE_CHECKING:
    from collections.abc import Callable

    import pytest

    from cnes_domain.control_plane.commands import BindRunDispatch
    from cnes_domain.control_plane.entities import RunDispatch

__all__ = ["adapter", "clock", "executor", "race", "store"]


def _between_bind_read_and_write(
    race: _Race, monkeypatch: pytest.MonkeyPatch, action: Callable[[], None]
) -> None:
    bind = race.adapter.bind_run_dispatch
    transact: Any = race.adapter._transact

    def interleaved(*args: object) -> None:
        monkeypatch.setattr(race.adapter, "_transact", transact)
        action()
        transact(*args)

    def racing_bind(command: BindRunDispatch) -> RunDispatch:
        monkeypatch.setattr(race.adapter, "bind_run_dispatch", bind)
        monkeypatch.setattr(race.adapter, "_transact", interleaved)
        return bind(command)

    monkeypatch.setattr(race.adapter, "bind_run_dispatch", racing_bind)


def test_unidade_opcional_degradada_durante_o_bind_nao_cancela_a_execucao(
    race: _Race, monkeypatch: pytest.MonkeyPatch
) -> None:
    _seed(race.adapter, manifests=_full_manifests())

    def degrade() -> None:
        request = race.executor.started[-1]
        units = race.adapter.list_run_units(_TENANT, _RUN_ID)
        optional = next(unit for unit in units if unit.source_type == "CNES_NACIONAL")
        race.worker(fail=True, notify=False).execute(race.claim(request, optional.unit_id))
        assert race.run().missing_sources == (_OPTIONAL,)

    _between_bind_read_and_write(race, monkeypatch, degrade)

    result = race.coordinator().resume(_TENANT, _RUN_ID)

    dispatch = _stored_dispatch(race.adapter)
    assert dispatch.state is DispatchState.STARTED
    assert dispatch.execution_ref == result.execution_ref
    assert race.executor.canceled == []
    assert race.run().state is RunState.PROCESSING
