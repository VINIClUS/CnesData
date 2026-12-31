"""Corridas do gate de ambiente (fence de promoção + semáforo) no DynamoDB Local compartilhado."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from functools import partial
from threading import Barrier
from typing import TYPE_CHECKING, Any, cast
from uuid import uuid4

import pytest

from cnes_domain.control_plane.errors import Conflict
from cnes_domain.environment_gate.execution_quota import (
    AttemptOutcome,
    AttemptStatus,
    ConsumeExecutionAttempt,
    execution_period,
)
from cnes_domain.environment_gate.gate import (
    AcquireUnitPermit,
    AcquisitionStatus,
    AttemptRefund,
    ClosePromotionFence,
    FenceState,
    PermitAcquisition,
    PermitHolder,
    ReanchorUnitPermit,
    ReleaseUnitPermit,
    UnitPermit,
)
from cnes_domain.environment_gate.ports import (
    DeferralReason,
    DispatchDeferred,
    ExecutionObservation,
    ExecutionPresence,
    UnitAdmission,
)
from cnes_domain.kernel.types import TenantId
from cnes_domain.orchestration.dispatch_admission import AdmissionDependencies, EnvironmentAdmission
from cnes_infra.control_plane.dynamodb_keys import item_key
from cnes_infra.control_plane_store.dynamodb_adapter import DynamoDBControlPlane
from cnes_infra.control_plane_store.dynamodb_environment_gate import attempts_key, semaphore_key
from tests.integration.aws.conftest import _client, _create_table

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator

pytestmark = [pytest.mark.dynamodb_local, pytest.mark.s3_integration]

NOW = datetime(2026, 10, 11, 12, tzinfo=UTC)
MIDDLE = NOW + timedelta(minutes=10)
LATE = NOW + timedelta(minutes=30)
PROMOTION = "release-race"
_ROUNDS = 12
_CONTENDERS = 8
_BARRIER_SECONDS = 30
_ATTEMPT_LIMIT = 200
_ATTEMPT_CONTENDERS = 120


@pytest.fixture
def gate(emulator_endpoints: Any) -> Iterator[DynamoDBControlPlane]:
    client = _client("dynamodb", emulator_endpoints.dynamodb)
    table_name = f"prod007-gate-{uuid4().hex[:12]}"
    _create_table(client, table_name)
    yield DynamoDBControlPlane(client, table_name, lambda: NOW)
    client.delete_table(TableName=table_name)


def _holder(index: int) -> PermitHolder:
    return PermitHolder(TenantId("354130"), f"run-{index:02d}", f"{index:016x}")


def _acquire(environment: str, index: int) -> AcquireUnitPermit:
    return AcquireUnitPermit(environment, _holder(index), NOW, 300)


def _race(*actions: Callable[[], object]) -> list[object]:
    barrier = Barrier(len(actions), timeout=_BARRIER_SECONDS)

    def run(action: Callable[[], object]) -> object:
        barrier.wait()
        return action()

    with ThreadPoolExecutor(max_workers=len(actions)) as pool:
        futures = [pool.submit(run, action) for action in actions]
        return [future.result() for future in futures]


def _acquire_against_close(
    gate: DynamoDBControlPlane,
    environment: str,
) -> tuple[PermitAcquisition, bool]:
    close = ClosePromotionFence(environment, PROMOTION, NOW)
    acquisition, closed = _race(
        lambda: gate.acquire_unit_permit(_acquire(environment, 1)),
        lambda: gate.close_promotion_fence(close),
    )
    return cast("PermitAcquisition", acquisition), cast("bool", closed)


class _AbsentProbe:
    def probe(self, dispatch_id: str) -> ExecutionObservation:
        return ExecutionObservation(ExecutionPresence.ABSENT, None)


def _reanchor_against_absence_release(
    gate: DynamoDBControlPlane,
    environment: str,
) -> tuple[UnitPermit, bool, bool]:
    permit = cast("UnitPermit", gate.acquire_unit_permit(_acquire(environment, 1)).permit)
    reanchor = ReanchorUnitPermit(environment, permit.token, LATE)
    release = ReleaseUnitPermit(environment, permit.token, LATE, permit.acquired_at)
    reanchored, released = _race(
        lambda: gate.reanchor_unit_permit(reanchor),
        lambda: gate.release_unit_permit(release),
    )
    return permit, cast("bool", reanchored), cast("bool", released)


def _reanchors_out_of_order(
    gate: DynamoDBControlPlane,
    environment: str,
) -> tuple[UnitPermit, list[object]]:
    permit = cast("UnitPermit", gate.acquire_unit_permit(_acquire(environment, 1)).permit)
    late = ReanchorUnitPermit(environment, permit.token, LATE)
    middle = ReanchorUnitPermit(environment, permit.token, MIDDLE)
    results = _race(
        lambda: gate.reanchor_unit_permit(late),
        lambda: gate.reanchor_unit_permit(middle),
    )
    return permit, results


def _late_reentry_against_rival(gate: DynamoDBControlPlane, environment: str) -> list[object]:
    gate.acquire_unit_permit(_acquire(environment, 1))
    admission = EnvironmentAdmission(AdmissionDependencies(gate, _AbsentProbe()), environment, 300)
    return _race(
        lambda: admission.admit(_holder(1), LATE),
        lambda: admission.admit(_holder(2), LATE),
    )


def _attempt(
    caller: DynamoDBControlPlane,
    environment: str,
    index: int,
) -> Callable[[], AttemptOutcome]:
    command = ConsumeExecutionAttempt(environment, execution_period(NOW), f"{index:016x}", NOW)
    return lambda: caller.consume_execution_attempt(command)


def _stored_attempts(gate: DynamoDBControlPlane, environment: str) -> tuple[int, int]:
    key = item_key(*attempts_key(environment, execution_period(NOW)))
    item = gate._client.get_item(TableName=gate._table_name, Key=key, ConsistentRead=True)["Item"]
    return int(item["attempts"]["N"]), len(item["dispatch_ids"]["SS"])


def test_acquires_concorrentes_tem_no_maximo_um_vencedor(gate: DynamoDBControlPlane) -> None:
    for round_index in range(_ROUNDS):
        environment = f"race-acquire-{round_index}"
        commands = [_acquire(environment, index) for index in range(1, _CONTENDERS + 1)]

        results = _race(
            *(lambda command=command: gate.acquire_unit_permit(command) for command in commands)
        )

        acquisitions = [cast("PermitAcquisition", result) for result in results]
        winners = [item for item in acquisitions if item.status is AcquisitionStatus.ACQUIRED]
        holder = gate.observe_environment_gate(environment).permit
        assert len(winners) == 1
        assert holder is not None
        assert holder == winners[0].permit
        assert holder.token == 1
        losers = [item for item in acquisitions if item is not winners[0]]
        assert losers == [PermitAcquisition(AcquisitionStatus.HELD, holder)] * (_CONTENDERS - 1)


def test_fence_em_corrida_com_acquire_nunca_libera_start_sem_bind(
    gate: DynamoDBControlPlane,
) -> None:
    for round_index in range(_ROUNDS):
        environment = f"race-fence-{round_index}"

        acquisition, closed = _acquire_against_close(gate, environment)

        drain = gate.observe_environment_gate(environment)
        late = gate.acquire_unit_permit(_acquire(environment, 2))
        assert closed is True
        assert drain.fence.state is FenceState.CLOSED
        assert late == PermitAcquisition(AcquisitionStatus.FENCE_CLOSED, drain.permit)
        if acquisition.status is AcquisitionStatus.ACQUIRED:
            assert drain.permit == acquisition.permit
            assert drain.permit is not None
            assert drain.permit.execution_ref is None
        else:
            assert acquisition == PermitAcquisition(AcquisitionStatus.FENCE_CLOSED, None)
            assert drain.permit is None


def test_reanchor_em_corrida_com_liberacao_por_ausencia_tem_um_vencedor(
    gate: DynamoDBControlPlane,
) -> None:
    for round_index in range(_ROUNDS):
        environment = f"race-reanchor-{round_index}"

        permit, reanchored, released = _reanchor_against_absence_release(gate, environment)

        current = gate.observe_environment_gate(environment).permit
        assert reanchored is not released
        assert current == (replace(permit, acquired_at=LATE) if reanchored else None)


def test_reentrada_tardia_em_corrida_com_rival_admite_no_maximo_um(
    gate: DynamoDBControlPlane,
) -> None:
    for round_index in range(_ROUNDS):
        environment = f"race-reentry-{round_index}"

        results = _late_reentry_against_rival(gate, environment)

        admitted = [result for result in results if isinstance(result, UnitAdmission)]
        deferred = [result for result in results if not isinstance(result, UnitAdmission)]
        current = gate.observe_environment_gate(environment).permit
        assert len(admitted) == 1, results
        assert deferred == [DispatchDeferred(DeferralReason.PERMIT_HELD)]
        assert current is not None
        assert current.token == admitted[0].token
        assert current.holder == _holder(results.index(admitted[0]) + 1)


def test_inicial_e_recovery_somam_exatamente_200(
    gate: DynamoDBControlPlane,
    emulator_endpoints: Any,
) -> None:
    recovery = DynamoDBControlPlane(
        _client("dynamodb", emulator_endpoints.dynamodb),
        gate._table_name,
        lambda: NOW,
    )
    callers = (gate, recovery) * _ATTEMPT_CONTENDERS
    environment = "race-attempts"

    results = _race(*(_attempt(caller, environment, index) for index, caller in enumerate(callers)))

    outcomes = [cast("AttemptOutcome", result) for result in results]
    counted = [item.attempts for item in outcomes if item.status is AttemptStatus.COUNTED]
    exhausted = [item.attempts for item in outcomes if item.status is AttemptStatus.EXHAUSTED]
    assert sorted(counted) == list(range(1, _ATTEMPT_LIMIT + 1))
    assert exhausted == [_ATTEMPT_LIMIT] * (len(callers) - _ATTEMPT_LIMIT)
    assert _stored_attempts(gate, environment) == (_ATTEMPT_LIMIT, _ATTEMPT_LIMIT)


def _released(gate: DynamoDBControlPlane, release: ReleaseUnitPermit) -> bool:
    # Contenders of one transaction may exhaust their retries: the next pass is what settles it.
    try:
        return gate.release_unit_permit(release)
    except Conflict:
        return False


def _refused_permit(gate: DynamoDBControlPlane, environment: str) -> ReleaseUnitPermit:
    month = execution_period(NOW)
    holder = _holder(1)
    permit = cast("UnitPermit", gate.acquire_unit_permit(_acquire(environment, 1)).permit)
    _attempt(gate, environment, 1)()
    gate._client.update_item(
        TableName=gate._table_name,
        Key=item_key(*semaphore_key(environment)),
        UpdateExpression="SET start_state = :refused, attempt_period = :month",
        ExpressionAttributeValues={":refused": {"S": "REFUSED"}, ":month": {"S": month}},
    )
    refund = AttemptRefund(month, holder.dispatch_id)
    proof = b'{"resolution":"START_REFUSED"}\n'
    return ReleaseUnitPermit(
        environment, permit.token, LATE, permit.acquired_at, None, "START_REFUSED", proof, refund
    )


def test_liberacoes_concorrentes_da_recusa_devolvem_uma_vez(gate: DynamoDBControlPlane) -> None:
    for round_index in range(_ROUNDS):
        environment = f"race-refund-{round_index}"
        for index in (2, 3):
            _attempt(gate, environment, index)()
        release = _refused_permit(gate, environment)

        results = _race(*[partial(_released, gate, release)] * _CONTENDERS)
        results.append(gate.release_unit_permit(release))

        assert results.count(True) == 1
        assert _stored_attempts(gate, environment) == (2, 2)


def test_reanchors_concorrentes_nunca_recuam_o_anchor(gate: DynamoDBControlPlane) -> None:
    for round_index in range(_ROUNDS):
        environment = f"race-monotonic-{round_index}"

        permit, (late, _) = _reanchors_out_of_order(gate, environment)

        stale = ReanchorUnitPermit(environment, permit.token, NOW)
        assert late is True
        assert gate.reanchor_unit_permit(stale) is False
        current = gate.observe_environment_gate(environment).permit
        assert current == replace(permit, acquired_at=LATE)
