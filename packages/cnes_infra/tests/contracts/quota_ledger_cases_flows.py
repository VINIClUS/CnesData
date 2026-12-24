"""Cenários de settle, reconcile_expired, companion e contagem do contrato do livro de cota."""

from __future__ import annotations

from datetime import timedelta
from itertools import pairwise
from typing import TYPE_CHECKING

import pytest

from cnes_domain.billing.core.commands import AuthorizedRunCommand, CreateBilledTenantCommand
from cnes_domain.billing.core.errors import PermanentBillingError, RetryableBillingError
from cnes_domain.billing.core.execution import PublicationGuard, RunExecutionBindingCommand
from cnes_domain.billing.core.models import CapacityKind, RunAuthorization
from cnes_domain.billing.inbox.events import ReservationRecoveryRequest, ReservationRecoveryResult
from cnes_domain.billing.revocation.service import FailDeniedPublicationCommand, RevokeRunCommand
from cnes_domain.control_plane.commands import PublicationPermit, PublishDataset, TransitionRun
from cnes_domain.control_plane.entities import DatasetVersion, OutboxEvent, Tenant
from cnes_domain.control_plane.enums import RunState
from cnes_domain.kernel.types import TenantId
from cnes_infra.billing.core.keys import capacity_usage_key
from cnes_infra.control_plane.dynamodb_keys import run_entity_key
from cnes_infra.control_plane_store.edge_registration import EntitlementFence, NewEdgeAgent
from packages.cnes_infra.tests.billing.billing_factories import NOW, make_create_command, make_link
from packages.cnes_infra.tests.billing.quota_support import (
    ACCOUNT,
    TENANT,
    make_analytics_command,
    make_capacity_command,
    make_run_request,
)
from packages.cnes_infra.tests.contracts.quota_ledger_cases_reserve import (
    CAPACITY,
    LATER,
    RUN,
    SETTLED_SCAN,
    counters,
    reserve_run,
    status_of,
)
from packages.cnes_infra.tests.contracts.quota_ledger_subject import SHADOW

if TYPE_CHECKING:
    from cnes_infra.control_plane_store.dynamodb_adapter import DynamoDBControlPlane
    from packages.cnes_infra.tests.contracts.quota_ledger_subject import QuotaSubject

NEW = TenantId("tenant-new")
RUN_ID = "run-01"
PENDING = "BILLING_PENDING_CAPACITY"


def event_of(event_type: str) -> OutboxEvent:
    return OutboxEvent(
        tenant_id=TENANT,
        event_id=f"{event_type}:{RUN_ID}",
        event_type=event_type,
        aggregate_id=RUN_ID,
        payload={},
        created_at=NOW,
        delivered_at=None,
    )


def advance(plane: DynamoDBControlPlane, *states: RunState) -> None:
    for expected, new in pairwise(states):
        command = TransitionRun(
            tenant_id=TENANT,
            run_id=RUN_ID,
            expected_state=expected,
            new_state=new,
            missing_sources=(),
        )
        plane.transition_run(command, event_of(f"run.{new.value.lower()}"))


def publishing(subject: QuotaSubject) -> DynamoDBControlPlane:
    reserve_run(subject)
    plane = subject.plane()
    advance(plane, RunState.WAITING_INPUTS, RunState.PROCESSING, RunState.PUBLISHING)
    return plane


def publish_command() -> PublishDataset:
    guard = PublicationGuard(
        billing_account_id=ACCOUNT,
        expected_entitlement_version=1,
        expected_run_fencing_token=0,
        checked_at=NOW,
    )
    permit = PublicationPermit(
        tenant_id=TENANT,
        run_id=RUN_ID,
        policy_version=1,
        fencing_token=0,
        binding_context=guard,
    )
    version = DatasetVersion(
        tenant_id=TENANT,
        dataset_name="cnes_vinculos",
        version_id=RUN_ID,
        run_id=RUN_ID,
        run_manifest_key=f"reconciliation/{TENANT}/2026-08/{RUN_ID}/run-manifest.json",
        created_at=NOW,
    )
    return PublishDataset(
        version=version,
        pointer_name="current",
        expected_version_id=None,
        final_state=RunState.PUBLISHED,
        missing_sources=(),
        publication_permit=permit,
        event=event_of("dataset.published"),
    )


def new_agent(reservation_id: str, agent_id: str = "agent-01") -> NewEdgeAgent:
    fence = EntitlementFence(ACCOUNT, 1)
    return NewEdgeAgent(TENANT, agent_id, "a" * 64, NOW, reservation_id, fence)


def reserve_tenant(subject: QuotaSubject) -> str:
    command = make_capacity_command(
        CapacityKind.TENANT, 3, tenant_id=NEW, resource_id=NEW, idempotency_key="cap-new"
    )
    return subject.quota.reserve_capacity(command).reservation_id


def billed_tenant(reservation_id: str) -> CreateBilledTenantCommand:
    tenant = Tenant(tenant_id=NEW, municipality_name="Epitacio", created_at=NOW)
    return CreateBilledTenantCommand(
        tenant=tenant,
        link=make_link(ACCOUNT, NEW),
        reservation_id=reservation_id,
        idempotency_key="bt-01",
        creator_issuer="https://issuer",
    )


def _reconcile(subject: QuotaSubject, cursor: str | None = None) -> ReservationRecoveryResult:
    request = ReservationRecoveryRequest(subject.clock.now(), 10 if cursor else 1, cursor)
    return subject.quota.reconcile_expired_reservations(request)


def reconcile_all(subject: QuotaSubject) -> ReservationRecoveryResult:
    request = ReservationRecoveryRequest(subject.clock.now(), 10, None)
    return subject.quota.reconcile_expired_reservations(request)


def _case_publicacao_consome_a_reserva_na_mesma_transacao(subject: QuotaSubject) -> None:
    plane = publishing(subject)
    plane.publish_dataset(publish_command())
    assert status_of(subject, RUN) == "consumed"
    assert counters(subject, ("consumed_runs", *SETTLED_SCAN)) == (1, 0, 1_000, 1_000)
    assert subject.observe().event("quota.consumed")["actual_scan_bytes"] == 1_000


def _case_publicacao_negada_libera_a_reserva_na_mesma_transacao(subject: QuotaSubject) -> None:
    publishing(subject)
    command = FailDeniedPublicationCommand(TENANT, RUN_ID, 0, "revoked", NOW)
    assert subject.store.fail_denied_publication(command, event_of("run.failed")) is True
    assert status_of(subject, RUN) == "released"
    assert counters(subject, ("consumed_runs", *SETTLED_SCAN)) == (1, 0, 0, 0)
    assert subject.observe().event("quota.released")["reason_code"] == "revoked"


def _case_agente_edge_consome_a_reserva_de_capacidade(subject: QuotaSubject) -> None:
    reservation = subject.quota.reserve_capacity(make_capacity_command())
    creation = subject.plane().create_edge_agent(new_agent(reservation.reservation_id))
    assert creation.created is True
    assert status_of(subject, reservation.reservation_id) == "consumed"
    assert counters(subject, ("agent_count",), CAPACITY) == (1,)
    assert subject.observe().event("quota.consumed")["resource_id"] == "agent-01"


def _case_agente_edge_recusa_reserva_de_outro_agente(subject: QuotaSubject) -> None:
    command = make_capacity_command(resource_id="agent-02", idempotency_key="cap-02")
    reservation = subject.quota.reserve_capacity(command)
    with pytest.raises(RetryableBillingError, match="capacity_reservation_expired"):
        subject.plane().create_edge_agent(new_agent(reservation.reservation_id))
    assert status_of(subject, reservation.reservation_id) == "reserved"


def _case_tenant_faturado_consome_a_reserva_de_tenant(subject: QuotaSubject) -> None:
    reservation_id = reserve_tenant(subject)
    tenant = subject.plane().create_billed_tenant(billed_tenant(reservation_id))
    assert tenant.tenant_id == NEW
    assert status_of(subject, reservation_id) == "consumed"
    assert counters(subject, ("tenant_count", "agent_count"), CAPACITY) == (2, 0)
    assert "quota.consumed" in subject.observe().event_types()


def _case_tenant_faturado_recusa_reserva_vencida(subject: QuotaSubject) -> None:
    reservation_id = reserve_tenant(subject)
    subject.clock.advance(LATER)
    with pytest.raises(PermanentBillingError, match="capacity_reservation_invalid"):
        subject.plane().create_billed_tenant(billed_tenant(reservation_id))
    assert status_of(subject, reservation_id) == "reserved"


def _case_run_vencido_ausente_libera_e_devolve_o_run(subject: QuotaSubject) -> None:
    reserve_run(subject)
    subject.delete(run_entity_key(TENANT, RUN_ID))
    subject.clock.advance(LATER)
    assert reconcile_all(subject) == ReservationRecoveryResult(1, 1, None)
    assert status_of(subject, RUN) == "released"
    assert counters(subject, ("consumed_runs", *SETTLED_SCAN)) == (0, 0, 0, 0)
    assert subject.observe().event("quota.released")["reason_code"] == "run_absent"


def _case_run_vencido_terminal_e_consumido(subject: QuotaSubject) -> None:
    reserve_run(subject)
    advance(subject.plane(), RunState.WAITING_INPUTS, RunState.FAILED)
    subject.clock.advance(LATER)
    assert reconcile_all(subject) == ReservationRecoveryResult(1, 0, None)
    assert status_of(subject, RUN) == "consumed"
    assert counters(subject, ("consumed_runs", *SETTLED_SCAN)) == (1, 0, 1_000, 1_000)


def _case_run_vencido_ativo_renova_a_reserva(subject: QuotaSubject) -> None:
    reserve_run(subject)
    subject.clock.advance(LATER)
    assert reconcile_all(subject) == ReservationRecoveryResult(1, 0, None)
    reservation = subject.observe().reservation(RUN)
    renewed = (subject.clock.now() + timedelta(minutes=15)).isoformat()
    assert (reservation["status"], reservation["expires_at"]) == ("reserved", renewed)
    assert reconcile_all(subject) == ReservationRecoveryResult(0, 0, None)


def _case_reserva_analitica_vencida_e_liberada(subject: QuotaSubject) -> None:
    subject.quota.reserve_analytics(make_analytics_command())
    subject.clock.advance(LATER)
    assert reconcile_all(subject) == ReservationRecoveryResult(1, 1, None)
    assert status_of(subject, "res-query-01") == "released"
    names = ("analytics_reserved_scan_bytes", "analytics_committed_scan_bytes")
    assert counters(subject, names) == (0, 0)
    assert subject.observe().event("quota.released")["reason_code"] == "reservation_expired"


def _case_capacidade_vencida_com_recurso_e_consumida(subject: QuotaSubject) -> None:
    reservation = subject.quota.reserve_capacity(make_capacity_command())
    unfenced = NewEdgeAgent(TENANT, "agent-01", "a" * 64, NOW, reservation.reservation_id)
    subject.plane().create_edge_agent(unfenced)
    subject.clock.advance(LATER)
    assert reconcile_all(subject) == ReservationRecoveryResult(1, 0, None)
    assert status_of(subject, reservation.reservation_id) == "consumed"
    assert counters(subject, ("agent_count",), CAPACITY) == (1,)


def _case_capacidade_vencida_sem_recurso_e_liberada(subject: QuotaSubject) -> None:
    reservation = subject.quota.reserve_capacity(make_capacity_command())
    subject.clock.advance(LATER)
    assert reconcile_all(subject) == ReservationRecoveryResult(1, 1, None)
    assert status_of(subject, reservation.reservation_id) == "released"
    assert counters(subject, ("agent_count",), CAPACITY) == (0,)
    assert subject.observe().event("quota.released")["reason_code"] == "resource_absent"


def _case_reconciliacao_pagina_pelo_cursor(subject: QuotaSubject) -> None:
    subject.quota.reserve_analytics(make_analytics_command())
    second = make_analytics_command(query_id="query-02", idempotency_key="aq-02")
    subject.quota.reserve_analytics(second)
    subject.clock.advance(LATER)
    first = _reconcile(subject)
    assert (first.examined, first.released) == (1, 1)
    assert first.next_cursor is not None
    assert _reconcile(subject, first.next_cursor) == ReservationRecoveryResult(1, 1, None)
    with pytest.raises(PermanentBillingError, match="invalid_recovery_cursor"):
        _reconcile(subject, "e30")


def _case_run_sem_medicao_cria_run_e_companion(subject: QuotaSubject) -> None:
    authorization = RunAuthorization(ACCOUNT, "plan_v1", 1, 4, None, NOW)
    command = AuthorizedRunCommand(make_run_request(), authorization)
    plane = subject.plane()
    run = plane.create_unmetered_run(command)
    assert plane.create_unmetered_run(command) == run
    view = subject.observe()
    assert view.companions[RUN_ID]["authorization"]["budget_reservation_id"] is None
    assert (view.reservations, view.event_types()) == ({}, ["run.authorized"])


def _case_vinculo_de_execucao_regrava_o_companion(subject: QuotaSubject) -> None:
    reserve_run(subject)
    command = RunExecutionBindingCommand(
        tenant_id=TENANT,
        run_id=RUN_ID,
        wave_id="1" * 16,
        dispatch_id="d" * 16,
        generation=1,
        execution_ref="exec-1",
        unit_ids=("unit-001",),
        expected_previous_dispatch_id=None,
        expected_previous_execution_ref=None,
        expected_entitlement_version=1,
        expected_fencing_token=0,
        bound_at=NOW,
    )
    bound = subject.plane().bind_run_execution(command)
    assert subject.plane().bind_run_execution(command) == bound
    companion = subject.observe().companions[RUN_ID]
    assert (companion["execution_ref"], companion["execution_generation"]) == ("exec-1", 1)


def _case_revogacao_cerca_o_companion(subject: QuotaSubject) -> None:
    reserve_run(subject)
    command = RevokeRunCommand(TENANT, RUN_ID, RunState.WAITING_INPUTS, 0, "revoked", NOW)
    fenced = subject.store.request_run_revocation(command, event_of("run.revocation_requested"))
    assert (fenced.cancel_requested, fenced.fencing_token) == (True, 1)
    companion = subject.observe().companions[RUN_ID]
    assert (companion["cancel_requested"], companion["fencing_token"]) == (True, 1)


def _case_agente_sem_reserva_conta_na_conta_ou_no_pendente(subject: QuotaSubject) -> None:
    plane = subject.plane(SHADOW)
    plane.register_edge_agent(TenantId("tenant-a"), "agent-a", "a" * 64, NOW)
    plane.register_edge_agent(NEW, "agent-b", "b" * 64, NOW)
    assert counters(subject, ("tenant_count", "agent_count"), CAPACITY) == (1, 1)
    assert counters(subject, ("agent_count",), PENDING) == (1,)


def _case_tenant_novo_transfere_o_pendente_para_a_conta(subject: QuotaSubject) -> None:
    plane = subject.plane(SHADOW)
    plane.register_edge_agent(NEW, "agent-b", "b" * 64, NOW)
    plane.create_billed_tenant(billed_tenant("res-ignorada"))
    assert counters(subject, ("tenant_count", "agent_count"), CAPACITY) == (2, 1)
    assert not any(key.endswith(PENDING) for key in subject.observe().counters)


def _case_conta_nova_semeia_a_capacidade_com_o_pendente(subject: QuotaSubject) -> None:
    subject.plane(SHADOW).register_edge_agent(NEW, "agent-b", "b" * 64, NOW)
    subject.put_tenant(NEW)
    subject.catalog.create_account(make_create_command("ba_02", NEW, "create-02"))
    seeded = subject.observe().counters["|".join(capacity_usage_key("ba_02"))]
    assert (seeded["tenant_count"], seeded["agent_count"]) == (1, 1)
    assert not any(key.endswith(PENDING) for key in subject.observe().counters)


FLOW_RUNNERS = (
    _case_publicacao_consome_a_reserva_na_mesma_transacao,
    _case_publicacao_negada_libera_a_reserva_na_mesma_transacao,
    _case_agente_edge_consome_a_reserva_de_capacidade,
    _case_agente_edge_recusa_reserva_de_outro_agente,
    _case_tenant_faturado_consome_a_reserva_de_tenant,
    _case_tenant_faturado_recusa_reserva_vencida,
    _case_run_vencido_ausente_libera_e_devolve_o_run,
    _case_run_vencido_terminal_e_consumido,
    _case_run_vencido_ativo_renova_a_reserva,
    _case_reserva_analitica_vencida_e_liberada,
    _case_capacidade_vencida_com_recurso_e_consumida,
    _case_capacidade_vencida_sem_recurso_e_liberada,
    _case_reconciliacao_pagina_pelo_cursor,
    _case_run_sem_medicao_cria_run_e_companion,
    _case_vinculo_de_execucao_regrava_o_companion,
    _case_revogacao_cerca_o_companion,
    _case_agente_sem_reserva_conta_na_conta_ou_no_pendente,
    _case_tenant_novo_transfere_o_pendente_para_a_conta,
    _case_conta_nova_semeia_a_capacidade_com_o_pendente,
)
