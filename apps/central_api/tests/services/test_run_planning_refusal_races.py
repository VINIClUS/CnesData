"""Recusa interrompida ou concorrente: a prova fica no semáforo até a liberação do permit."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

import pytest
from botocore.exceptions import ClientError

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
from cnes_domain.control_plane.commands import FinishRunDispatch
from cnes_domain.control_plane.enums import DispatchOutcome, DispatchState
from cnes_domain.environment_gate.ports import DeferralReason, DispatchDeferred, UnitAdmission
from cnes_infra.executor.step_functions import ProcessorExecutionUnavailable
from packages.cnes_infra.tests.step_functions_refusal import RefusedOnceClient

if TYPE_CHECKING:
    from collections.abc import Callable
    from datetime import datetime

    from central_api.services.run_planning import RunPlanningService
    from cnes_domain.environment_gate.gate import PermitHolder, ReleaseUnitPermit
    from cnes_domain.orchestration.dispatch_admission import EnvironmentAdmission
    from cnes_infra.control_plane_store.dynamodb_adapter import DynamoDBControlPlane

__all__ = ["adapter", "clock", "store"]
_DENIED = "AccessDeniedException"
type _Refusal = tuple[RefusedOnceClient, RunPlanningService, EnvironmentAdmission]


@pytest.fixture
def refusal(
    adapter: DynamoDBControlPlane, store: _FakeObjectStore, clock: _MutableClock
) -> _Refusal:
    client = RefusedOnceClient(_DENIED)
    service, admission = _planned(adapter, store, clock, client)
    return client, service, admission


def _first_call(before: Callable[[], object], original: Callable[..., Any]) -> Callable[..., Any]:
    pending = [before]

    def call(*args: Any) -> Any:
        if pending:
            pending.pop()()
        return original(*args)

    return call


def _assert_second_generation_started(adapter: DynamoDBControlPlane) -> None:
    current = _stored_dispatch(adapter)
    assert (current.generation, current.state) == (2, DispatchState.STARTED)
    permit = adapter.observe_environment_gate("prod").permit
    assert permit is not None
    assert permit.holder.dispatch_id == current.dispatch_id


def test_recusa_com_consulta_falhando_no_settle_e_no_recover_libera_na_passada_seguinte(
    adapter: DynamoDBControlPlane, refusal: _Refusal
) -> None:
    client, service, _admission = refusal
    client.failing_probes = 3
    with pytest.raises(ProcessorExecutionUnavailable):
        service.launch(_TENANT, _RUN_ID)
    while client.failing_probes > 0:
        with pytest.raises(ProcessorExecutionUnavailable):
            service.recover()

    service.recover()

    _assert_second_generation_started(adapter)


def test_lancamento_concorrente_antes_do_settle_nao_perde_a_prova_da_recusa(
    adapter: DynamoDBControlPlane, refusal: _Refusal, monkeypatch: pytest.MonkeyPatch
) -> None:
    _client, service, admission = refusal
    settle: Callable[[PermitHolder, datetime], None] = admission.settle
    concurrent = _first_call(lambda: service.launch(_TENANT, _RUN_ID), settle)
    monkeypatch.setattr(admission, "settle", concurrent)

    with pytest.raises(ProcessorExecutionUnavailable, match=_DENIED):
        service.launch(_TENANT, _RUN_ID)
    service.recover()

    _assert_second_generation_started(adapter)


def test_lancamento_concorrente_antes_da_liberacao_assume_o_permit_uma_vez(
    adapter: DynamoDBControlPlane, refusal: _Refusal, monkeypatch: pytest.MonkeyPatch
) -> None:
    client, service, _admission = refusal
    release: Callable[[ReleaseUnitPermit], bool] = adapter.release_unit_permit
    concurrent = _first_call(lambda: service.launch(_TENANT, _RUN_ID), release)
    monkeypatch.setattr(adapter, "release_unit_permit", concurrent)

    with pytest.raises(ProcessorExecutionUnavailable, match=_DENIED):
        service.launch(_TENANT, _RUN_ID)

    _assert_second_generation_started(adapter)
    assert len(client.starts) == 2


def test_queda_entre_fechar_o_dispatch_e_liberar_e_corrigida_apos_nova_geracao(
    adapter: DynamoDBControlPlane, refusal: _Refusal, monkeypatch: pytest.MonkeyPatch
) -> None:
    client, service, _admission = refusal
    release: Callable[[ReleaseUnitPermit], bool] = adapter.release_unit_permit

    def crash() -> None:
        raise TimeoutError("release")

    monkeypatch.setattr(adapter, "release_unit_permit", _first_call(crash, release))
    with pytest.raises(TimeoutError, match="release"):
        service.launch(_TENANT, _RUN_ID)
    client.failing_probes = 1
    with pytest.raises((ProcessorExecutionUnavailable, ClientError)):
        service.launch(_TENANT, _RUN_ID)
    assert _stored_dispatch(adapter).generation == 2

    service.recover()

    _assert_second_generation_started(adapter)


def _revoke(adapter: DynamoDBControlPlane, now: datetime) -> None:
    sending = _stored_dispatch(adapter)
    adapter.finish_run_dispatch(
        FinishRunDispatch(
            tenant_id=sending.tenant_id,
            run_id=sending.run_id,
            dispatch_id=sending.dispatch_id,
            outcome=DispatchOutcome.CANCELED,
            finished_at=now,
            claim=sending.start_claim,
        )
    )


def test_revogacao_com_envio_em_voo_mantem_o_erro_da_recusa_e_libera_o_ambiente(
    adapter: DynamoDBControlPlane, clock: _MutableClock, refusal: _Refusal
) -> None:
    client, service, admission = refusal
    client.while_sending = lambda: _revoke(adapter, clock.now())

    with pytest.raises(ProcessorExecutionUnavailable, match=_DENIED):
        service.launch(_TENANT, _RUN_ID)

    assert _stored_dispatch(adapter).terminal_outcome is DispatchOutcome.CANCELED
    assert isinstance(admission.admit(_RIVAL, clock.now()), UnitAdmission)


def test_revogacao_com_envio_ambiguo_mantem_o_permit(
    adapter: DynamoDBControlPlane, store: _FakeObjectStore, clock: _MutableClock
) -> None:
    client = RefusedOnceClient("ThrottlingException")
    service, admission = _planned(adapter, store, clock, client)
    client.while_sending = lambda: _revoke(adapter, clock.now())

    with pytest.raises(ProcessorExecutionUnavailable, match="ThrottlingException"):
        service.launch(_TENANT, _RUN_ID)

    held = DispatchDeferred(DeferralReason.PERMIT_HELD)
    assert admission.admit(_RIVAL, clock.now()) == held
