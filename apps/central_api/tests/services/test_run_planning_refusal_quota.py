"""Recusa provada devolve a tentativa do mês; o que não tem prova continua contado."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any

import pytest

from apps.central_api.tests.services.test_run_planning import (
    _RUN_ID,
    _TENANT,
    _FakeObjectStore,
    _MutableClock,
    _stored_dispatch,
    adapter,
    clock,
    store,
)
from apps.central_api.tests.services.test_run_planning_start_refused import _RIVAL, _planned
from cnes_domain.control_plane.enums import DispatchState
from cnes_domain.environment_gate.execution_quota import execution_period
from cnes_domain.environment_gate.ports import DeferralReason, DispatchDeferred, UnitAdmission
from cnes_infra.control_plane.dynamodb_keys import item_key
from cnes_infra.control_plane_store.dynamodb_environment_gate import attempts_key
from cnes_infra.executor.step_functions import ProcessorExecutionUnavailable
from packages.cnes_infra.tests.control_plane.test_execution_quota import attempts_item
from packages.cnes_infra.tests.step_functions_refusal import START_REFUSALS, RefusedOnceClient

if TYPE_CHECKING:
    from collections.abc import Callable

    from central_api.services.run_planning import RunPlanningService
    from cnes_domain.environment_gate.gate import ReleaseUnitPermit
    from cnes_domain.orchestration.dispatch_admission import EnvironmentAdmission
    from cnes_infra.control_plane_store.dynamodb_adapter import DynamoDBControlPlane

__all__ = ["adapter", "clock", "store"]
_DENIED = "AccessDeniedException"
_SPENT = tuple(f"{index:016x}" for index in range(0x1000, 0x1000 + 199))
_BEFORE_TURN = datetime(2026, 10, 31, 23, 59, 59, tzinfo=UTC)
_AFTER_TURN = datetime(2026, 11, 1, tzinfo=UTC)
type _Refusal = tuple[RefusedOnceClient, RunPlanningService, EnvironmentAdmission]


@pytest.fixture
def refusal(
    adapter: DynamoDBControlPlane, store: _FakeObjectStore, clock: _MutableClock
) -> _Refusal:
    client = RefusedOnceClient(_DENIED)
    service, admission = _planned(adapter, store, clock, client)
    return client, service, admission


def _counted(adapter: DynamoDBControlPlane, now: datetime) -> tuple[int, set[str]]:
    key = item_key(*attempts_key("prod", execution_period(now)))
    item = adapter._client.get_item(TableName=adapter._table_name, Key=key).get("Item", {})
    attempts = int(item.get("attempts", {"N": "0"})["N"])
    return attempts, set(item.get("dispatch_ids", {"SS": []})["SS"])


def _spend(adapter: DynamoDBControlPlane, now: datetime) -> None:
    adapter._client.put_item(TableName=adapter._table_name, Item=attempts_item("prod", now, _SPENT))


def _refuse(service: RunPlanningService, code: str = _DENIED) -> None:
    with pytest.raises(ProcessorExecutionUnavailable, match=code):
        service.launch(_TENANT, _RUN_ID)


@pytest.mark.parametrize("code", START_REFUSALS)
def test_recusa_persistente_nao_gasta_a_ultima_tentativa_do_mes(
    adapter: DynamoDBControlPlane, store: _FakeObjectStore, clock: _MutableClock, code: str
) -> None:
    client = RefusedOnceClient(code)
    client.refusals = 5
    service, admission = _planned(adapter, store, clock, client)
    _spend(adapter, clock.now())

    for _ in range(client.refusals):
        _refuse(service, code)
        assert _counted(adapter, clock.now()) == (199, set(_SPENT))
    service.launch(_TENANT, _RUN_ID)

    started = _stored_dispatch(adapter)
    assert (started.generation, started.state) == (6, DispatchState.STARTED)
    assert len(set(client.starts)) == len(client.starts) == 6
    assert _counted(adapter, clock.now()) == (200, {*_SPENT, started.dispatch_id})
    client.describe_execution(executionArn=str(started.execution_ref))["status"] = "SUCCEEDED"
    exhausted = DispatchDeferred(DeferralReason.MONTHLY_ATTEMPTS_EXHAUSTED)
    assert admission.admit(_RIVAL, clock.now()) == exhausted
    assert _counted(adapter, clock.now())[0] == 200


@pytest.mark.parametrize(
    "refusal_case", [*((code, 1) for code in START_REFUSALS), ("ThrottlingException", 0)]
)
def test_recusa_sem_prova_de_envio_unico_continua_contada(
    adapter: DynamoDBControlPlane,
    store: _FakeObjectStore,
    clock: _MutableClock,
    refusal_case: tuple[str, int],
) -> None:
    service, admission = _planned(adapter, store, clock, RefusedOnceClient(*refusal_case))

    _refuse(service, refusal_case[0])
    admission.reconcile(clock.now() + timedelta(hours=1))

    assert _counted(adapter, clock.now()) == (1, {_stored_dispatch(adapter).dispatch_id})


def test_recusa_de_outubro_liquidada_em_novembro_devolve_so_em_outubro(
    adapter: DynamoDBControlPlane, store: _FakeObjectStore
) -> None:
    clock = _MutableClock(_BEFORE_TURN)
    client = RefusedOnceClient(_DENIED)
    service, _admission = _planned(adapter, store, clock, client)
    _spend(adapter, _BEFORE_TURN)
    _spend(adapter, _AFTER_TURN)
    client.failing_probes = 1
    _refuse(service, "ThrottlingException")
    assert _counted(adapter, _BEFORE_TURN)[0] == 200
    clock.advance(timedelta(seconds=1))

    service.recover()

    started = _stored_dispatch(adapter).dispatch_id
    assert _counted(adapter, _BEFORE_TURN) == (199, set(_SPENT))
    assert _counted(adapter, _AFTER_TURN) == (200, {*_SPENT, started})


def _once(before: Callable[[], object], original: Callable[..., Any]) -> Callable[..., Any]:
    pending = [before]

    def call(*args: Any) -> Any:
        if pending:
            pending.pop()()
        return original(*args)

    return call


def test_queda_antes_de_liberar_devolve_uma_vez_na_passada_seguinte(
    adapter: DynamoDBControlPlane, refusal: _Refusal, monkeypatch: pytest.MonkeyPatch
) -> None:
    _client, service, admission = refusal
    release: Callable[[ReleaseUnitPermit], bool] = adapter.release_unit_permit

    def crash() -> None:
        raise TimeoutError("release")

    now = adapter._clock()
    _spend(adapter, now)
    monkeypatch.setattr(adapter, "release_unit_permit", _once(crash, release))
    with pytest.raises(TimeoutError, match="release"):
        service.launch(_TENANT, _RUN_ID)
    refused = _stored_dispatch(adapter).dispatch_id
    assert _counted(adapter, now) == (200, {*_SPENT, refused})

    for _ in range(3):
        admission.reconcile(now)

    assert _counted(adapter, now) == (199, set(_SPENT))


def test_liquidacoes_concorrentes_da_mesma_recusa_devolvem_uma_vez(
    adapter: DynamoDBControlPlane, refusal: _Refusal, monkeypatch: pytest.MonkeyPatch
) -> None:
    _client, service, admission = refusal
    release: Callable[[ReleaseUnitPermit], bool] = adapter.release_unit_permit
    now = adapter._clock()
    _spend(adapter, now)
    rival = _once(lambda: admission.reconcile(now), release)
    monkeypatch.setattr(adapter, "release_unit_permit", rival)

    _refuse(service)

    assert _counted(adapter, now) == (199, set(_SPENT))
    assert adapter.observe_environment_gate("prod").permit is None


def test_reentrada_atrasada_nao_conta_de_novo_a_tentativa_devolvida(
    adapter: DynamoDBControlPlane, refusal: _Refusal, monkeypatch: pytest.MonkeyPatch
) -> None:
    client, service, _admission = refusal
    consume = adapter.consume_execution_attempt
    now = adapter._clock()
    monkeypatch.setattr(
        adapter, "consume_execution_attempt", _once(lambda: _refuse(service), consume)
    )

    delayed = service.launch(_TENANT, _RUN_ID)

    assert delayed.deferred is DeferralReason.PERMIT_HELD
    assert len(client.starts) == 1
    assert _counted(adapter, now) == (0, set())
    assert isinstance(_admission.admit(_RIVAL, now), UnitAdmission)
    assert _counted(adapter, now) == (1, {_RIVAL.dispatch_id})


def test_execucao_compensada_continua_contada(
    adapter: DynamoDBControlPlane, refusal: _Refusal, monkeypatch: pytest.MonkeyPatch
) -> None:
    client, service, admission = refusal
    client.refusals = 0
    stopped: list[str] = []

    def stop(**kwargs: str) -> dict[str, Any]:
        stopped.append(kwargs["executionArn"])
        client.describe_execution(executionArn=kwargs["executionArn"])["status"] = "ABORTED"
        return {}

    def lost(*_args: object) -> None:
        raise TimeoutError("confirm")

    monkeypatch.setattr(client, "stop_execution", stop, raising=False)
    monkeypatch.setattr(admission, "confirm", lost)
    with pytest.raises(TimeoutError, match="confirm"):
        service.launch(_TENANT, _RUN_ID)

    now = adapter._clock()
    admission.reconcile(now)

    assert len(stopped) == 1
    assert adapter.observe_environment_gate("prod").permit is None
    assert _counted(adapter, now) == (1, {_stored_dispatch(adapter).dispatch_id})


def test_reserva_cancelada_antes_do_envio_continua_contada(
    adapter: DynamoDBControlPlane, refusal: _Refusal, monkeypatch: pytest.MonkeyPatch
) -> None:
    client, service, _admission = refusal
    monkeypatch.setattr(adapter, "claim_run_dispatch_start", lambda _command: None)

    launched = service.launch(_TENANT, _RUN_ID)

    canceled = _stored_dispatch(adapter)
    assert launched.deferred is DeferralReason.PERMIT_HELD
    assert (canceled.canceled_before_send, client.starts) == (True, [])
    assert _counted(adapter, adapter._clock()) == (1, {canceled.dispatch_id})
