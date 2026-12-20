"""Cenários de claim, espelho do dispatch, prova de tenant e leitura de capacidade do contrato."""

from __future__ import annotations

import json
from dataclasses import replace
from typing import TYPE_CHECKING, Any

from cnes_domain.billing.inbox import ReservationRecoveryResult
from cnes_domain.billing.models import CapacityKind
from cnes_domain.billing.revocation_models import CancelRunUnitsCommand
from cnes_domain.control_plane.commands import (
    BindRunDispatch,
    ClaimRunUnit,
    PutRunUnits,
    ReserveRunDispatch,
)
from cnes_domain.control_plane.enums import DispatchOutcome, DispatchState, RunState
from cnes_infra.billing._dynamodb_quota_items import encode_run_billing_state
from cnes_infra.billing.keys import capacity_usage_key
from cnes_infra.control_plane.billed_tenant import TENANT_CAPACITY_SCOPE
from cnes_infra.control_plane.dynamodb_keys import idempotency_key, run_entity_key
from packages.cnes_infra.tests.billing.billing_factories import NOW, TABLE_NAME
from packages.cnes_infra.tests.billing.quota_support import ACCOUNT, TENANT, make_capacity_command
from packages.cnes_infra.tests.billing.revocation_support import make_unit
from packages.cnes_infra.tests.contracts.quota_ledger_cases_flows import (
    NEW,
    RUN_ID,
    advance,
    reconcile_all,
    reserve_tenant,
)
from packages.cnes_infra.tests.contracts.quota_ledger_cases_reserve import (
    CAPACITY,
    LATER,
    counters,
    reserve_run,
    status_of,
)

if TYPE_CHECKING:
    from cnes_domain.control_plane.entities import RunDispatch, RunUnit
    from cnes_infra.control_plane.dynamodb_adapter import DynamoDBControlPlane
    from packages.cnes_infra.tests.contracts.quota_ledger_subject import QuotaSubject

LEASE_SECONDS = 300


def started_wave(subject: QuotaSubject, *unit_ids: str) -> tuple[DynamoDBControlPlane, RunDispatch]:
    reserve_run(subject)
    plane = subject.plane()
    advance(plane, RunState.WAITING_INPUTS, RunState.PROCESSING)
    units = tuple(make_unit(unit_id) for unit_id in unit_ids)
    plane.put_run_units(
        PutRunUnits(
            tenant_id=TENANT, run_id=RUN_ID, expected_run_state=RunState.PROCESSING, units=units
        )
    )
    reserved = plane.reserve_run_dispatch(
        ReserveRunDispatch(
            tenant_id=TENANT,
            run_id=RUN_ID,
            wave_id="1" * 16,
            unit_ids=unit_ids,
            now=subject.clock.now(),
            lease_seconds=LEASE_SECONDS,
        )
    )
    plane.bind_run_dispatch(
        BindRunDispatch(
            tenant_id=TENANT,
            run_id=RUN_ID,
            dispatch_id=reserved.dispatch_id,
            execution_ref="exec-1",
            now=subject.clock.now(),
            lease_seconds=LEASE_SECONDS,
        )
    )
    return plane, reserved


def _put_companion(
    subject: QuotaSubject, plane: DynamoDBControlPlane, dispatch: RunDispatch, **changes: Any
) -> None:
    state = plane.get_run_billing_state(TENANT, RUN_ID)
    assert state is not None
    bound = replace(
        state,
        execution_generation=dispatch.generation,
        execution_wave_id=dispatch.wave_id,
        execution_dispatch_id=dispatch.dispatch_id,
        execution_ref="exec-1",
        execution_unit_ids=dispatch.unit_ids,
        execution_status=DispatchState.STARTED,
        updated_at=subject.clock.now(),
    )
    item = encode_run_billing_state(replace(bound, **changes))
    subject.raw.put_item(TableName=TABLE_NAME, Item=item)


def _claim(
    subject: QuotaSubject, plane: DynamoDBControlPlane, dispatch: RunDispatch, unit_id: str
) -> RunUnit | None:
    command = ClaimRunUnit(
        tenant_id=TENANT,
        run_id=RUN_ID,
        unit_id=unit_id,
        dispatch_id=dispatch.dispatch_id,
        owner="worker-a",
        now=subject.clock.now(),
        lease_seconds=60,
    )
    return plane.claim_run_unit(command)


def _case_claim_de_run_com_cancelamento_solicitado_e_negado(subject: QuotaSubject) -> None:
    plane, dispatch = started_wave(subject, "unit-001", "unit-002")
    _put_companion(subject, plane, dispatch)
    assert _claim(subject, plane, dispatch, "unit-001") is not None
    _put_companion(subject, plane, dispatch, cancel_requested=True)
    assert _claim(subject, plane, dispatch, "unit-002") is None


def _case_revogacao_espelha_o_dispatch_no_companion_por_cas(subject: QuotaSubject) -> None:
    plane, dispatch = started_wave(subject, "unit-001")
    _put_companion(subject, plane, dispatch, cancel_requested=True, fencing_token=1)
    _put_run_state(subject, RunState.CANCELED)
    cancel = CancelRunUnitsCommand(TENANT, RUN_ID, 1, 98, None, NOW)
    first = subject.store.cancel_run_units(cancel)
    assert (first.canceled_unit_ids, first.next_cursor, first.run_canceled) == ((), None, True)
    companion = subject.observe().companions[RUN_ID]
    assert companion["execution_status"] == DispatchState.TERMINAL.value
    assert companion["execution_terminal_outcome"] == DispatchOutcome.CANCELED.value
    written = len(subject.wire.writes)
    assert subject.store.cancel_run_units(cancel).run_canceled is True
    assert len(subject.wire.writes) == written


def _put_run_state(subject: QuotaSubject, state: RunState) -> None:
    key = run_entity_key(TENANT, RUN_ID)
    item = subject.stored(key)
    assert item is not None
    run = json.loads(item["payload"]["S"])
    run["state"] = state.value
    subject.raw.put_item(TableName=TABLE_NAME, Item={**item, "payload": {"S": json.dumps(run)}})


def _seed_tenant_proof(subject: QuotaSubject, reservation_id: str) -> None:
    pk, sk = idempotency_key(NEW, TENANT_CAPACITY_SCOPE, reservation_id)
    marker = {"pk": {"S": pk}, "sk": {"S": sk}, "entity": {"S": "IDEMPOTENCYRECORD"}}
    subject.raw.put_item(TableName=TABLE_NAME, Item={**marker, "payload": {"S": "{}"}})


def _case_reserva_de_tenant_vencida_com_prova_e_consumida(subject: QuotaSubject) -> None:
    reservation_id = reserve_tenant(subject)
    before = counters(subject, ("tenant_count",), CAPACITY)
    _seed_tenant_proof(subject, reservation_id)
    subject.clock.advance(LATER)
    assert reconcile_all(subject) == ReservationRecoveryResult(1, 0, None)
    assert status_of(subject, reservation_id) == "consumed"
    assert counters(subject, ("tenant_count",), CAPACITY) == before


def _last_read(subject: QuotaSubject) -> dict[str, Any]:
    return json.loads(subject.wire.reads[-1])[1]


def _case_leitura_de_capacidade_devolve_o_contador_com_leitura_forte(
    subject: QuotaSubject,
) -> None:
    assert subject.capacity.get_capacity_count(ACCOUNT, CapacityKind.AGENT) == 0
    subject.quota.reserve_capacity(make_capacity_command())
    assert subject.capacity.get_capacity_count(ACCOUNT, CapacityKind.AGENT) == 1
    assert _last_read(subject)["ConsistentRead"] is True
    assert subject.capacity.get_capacity_count(ACCOUNT, CapacityKind.TENANT) == 1
    subject.delete(capacity_usage_key(ACCOUNT))
    assert subject.capacity.get_capacity_count(ACCOUNT, CapacityKind.AGENT) is None


EDGE_RUNNERS = (
    _case_claim_de_run_com_cancelamento_solicitado_e_negado,
    _case_revogacao_espelha_o_dispatch_no_companion_por_cas,
    _case_reserva_de_tenant_vencida_com_prova_e_consumida,
    _case_leitura_de_capacidade_devolve_o_contador_com_leitura_forte,
)
