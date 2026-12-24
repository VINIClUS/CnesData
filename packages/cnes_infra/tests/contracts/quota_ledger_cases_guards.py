"""Cenários de guarda do contrato do livro de cota: snapshot, acesso de commit e idempotência."""

from __future__ import annotations

from dataclasses import replace
from datetime import timedelta
from typing import TYPE_CHECKING

import pytest

from cnes_domain.billing.core.errors import (
    EntitlementDenied,
    IdempotencyConflict,
    PermanentBillingError,
    PublishDenied,
)
from cnes_domain.billing.core.models import SubscriptionStatus
from packages.cnes_infra.tests.billing.billing_factories import NOW
from packages.cnes_infra.tests.billing.quota_support import (
    HASH_B,
    make_analytics_command,
    make_capacity_command,
    make_quota_snapshot,
)
from packages.cnes_infra.tests.contracts.quota_ledger_cases_flows import (
    billed_tenant,
    new_agent,
    publish_command,
    publishing,
    reserve_tenant,
)
from packages.cnes_infra.tests.contracts.quota_ledger_cases_reserve import (
    CAPACITY,
    RUN,
    counters,
    reserve_run,
    status_of,
)

if TYPE_CHECKING:
    from packages.cnes_infra.tests.contracts.quota_ledger_subject import QuotaSubject

TRANSACTION = "transact_write_items"
ANALYTICS_SCAN = ("analytics_reserved_scan_bytes", "analytics_committed_scan_bytes")


def _case_snapshot_vencido_recusa_a_reserva_de_run(subject: QuotaSubject) -> None:
    subject.clock.advance(timedelta(days=31))
    with pytest.raises(EntitlementDenied, match="reason=snapshot_changed"):
        reserve_run(subject)
    assert subject.observe().reservations == {}


def _case_carencia_vencida_e_periodo_encerrado_recusam_a_reserva(subject: QuotaSubject) -> None:
    grace = {"subscription_status": SubscriptionStatus.PAST_DUE, "grace_until": NOW}
    subject.seed_snapshot(**grace)
    subject.clock.advance(timedelta(minutes=1))
    with pytest.raises(EntitlementDenied, match="reason=grace_expired"):
        reserve_run(subject, snapshot=replace(make_quota_snapshot(), **grace))
    ended = {"cancel_at_period_end": True, "period_end": NOW}
    subject.seed_snapshot(**ended)
    with pytest.raises(EntitlementDenied, match="reason=period_ended"):
        reserve_run(subject, snapshot=replace(make_quota_snapshot(), **ended))
    assert subject.observe().reservations == {}


def _case_replay_analitico_devolve_a_autorizacao_gravada(subject: QuotaSubject) -> None:
    first = subject.quota.reserve_analytics(make_analytics_command())
    subject.clock.advance(timedelta(seconds=30))
    assert subject.quota.reserve_analytics(make_analytics_command()) == first
    assert counters(subject, ANALYTICS_SCAN) == (1_000, 1_000)
    assert list(subject.observe().reservations) == ["res-query-01"]


def _case_capacidade_com_outro_hash_e_conflito_de_idempotencia(subject: QuotaSubject) -> None:
    subject.quota.reserve_capacity(make_capacity_command())
    with pytest.raises(IdempotencyConflict, match="key=cap-01"):
        subject.quota.reserve_capacity(make_capacity_command(request_hash=HASH_B))
    assert counters(subject, ("agent_count",), CAPACITY) == (1,)


def _case_capacidade_apos_vencer_a_idempotencia_colide(subject: QuotaSubject) -> None:
    subject.quota.reserve_capacity(make_capacity_command())
    subject.clock.advance(timedelta(days=1))
    with pytest.raises(PermanentBillingError, match="capacity_reservation_conflict"):
        subject.quota.reserve_capacity(make_capacity_command())
    assert counters(subject, ("agent_count",), CAPACITY) == (1,)


def _case_publicacao_recusa_snapshot_alterado_na_transacao(subject: QuotaSubject) -> None:
    plane = publishing(subject)
    subject.race(TRANSACTION, entitlement_version=2)
    with pytest.raises(PublishDenied, match="reason=stale_entitlement"):
        plane.publish_dataset(publish_command())
    assert status_of(subject, RUN) == "reserved"


def _case_agente_edge_recusa_snapshot_alterado(subject: QuotaSubject) -> None:
    reservation = subject.quota.reserve_capacity(make_capacity_command())
    subject.seed_snapshot(entitlement_version=2)
    with pytest.raises(EntitlementDenied, match="reason=snapshot_changed"):
        subject.plane().create_edge_agent(new_agent(reservation.reservation_id))
    assert status_of(subject, reservation.reservation_id) == "reserved"


def _case_tenant_faturado_recusa_snapshot_alterado_na_transacao(subject: QuotaSubject) -> None:
    reservation_id = reserve_tenant(subject)
    subject.race(TRANSACTION, entitlement_version=2)
    with pytest.raises(EntitlementDenied, match="reason=snapshot_changed"):
        subject.plane().create_billed_tenant(billed_tenant(reservation_id))
    assert status_of(subject, reservation_id) == "reserved"


GUARD_RUNNERS = (
    _case_snapshot_vencido_recusa_a_reserva_de_run,
    _case_carencia_vencida_e_periodo_encerrado_recusam_a_reserva,
    _case_replay_analitico_devolve_a_autorizacao_gravada,
    _case_capacidade_com_outro_hash_e_conflito_de_idempotencia,
    _case_capacidade_apos_vencer_a_idempotencia_colide,
    _case_publicacao_recusa_snapshot_alterado_na_transacao,
    _case_agente_edge_recusa_snapshot_alterado,
    _case_tenant_faturado_recusa_snapshot_alterado_na_transacao,
)
