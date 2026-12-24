"""Regressão do bind do run planning que perde a corrida para outra escrita no run."""

from __future__ import annotations

from typing import TYPE_CHECKING

from apps.central_api.tests.services.test_run_planning import (
    _RUN_ID,
    _TENANT,
    _run,
    _seed_full_chain,
    _service,
    _stored_dispatch,
    adapter,
    clock,
    executor,
    store,
)
from cnes_domain.control_plane.errors import Conflict, ControlPlaneErrorCode

if TYPE_CHECKING:
    from apps.central_api.tests.services.test_run_planning import (
        _FakeExecutor,
        _FakeObjectStore,
        _MutableClock,
    )
    from cnes_domain.control_plane.commands import BindRunDispatch
    from cnes_domain.control_plane.entities import RunDispatch
    from cnes_infra.control_plane_store.dynamodb_adapter import DynamoDBControlPlane

__all__ = ["adapter", "clock", "executor", "store"]


def test_bind_que_perde_a_corrida_nao_cancela_a_execucao(
    adapter: DynamoDBControlPlane,
    executor: _FakeExecutor,
    store: _FakeObjectStore,
    clock: _MutableClock,
) -> None:
    adapter.put_run(_run())
    _seed_full_chain(adapter, store)
    bind = adapter.bind_run_dispatch
    lost: list[BindRunDispatch] = []

    def lose_once(command: BindRunDispatch) -> RunDispatch:
        if not lost:
            lost.append(command)
            raise Conflict(ControlPlaneErrorCode.TRANSACTION_CONFLICT)
        return bind(command)

    adapter.bind_run_dispatch = lose_once

    _service(adapter, executor, store, clock).launch(_TENANT, _RUN_ID)

    started = f"exec-{executor.started[0].dispatch_id}"
    assert len(lost) == 1
    assert executor.canceled == []
    assert _stored_dispatch(adapter).execution_ref == started
