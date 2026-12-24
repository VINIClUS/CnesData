"""Cenários de reserve, consume e release do contrato do livro de cota."""

from __future__ import annotations

from dataclasses import replace
from datetime import timedelta
from typing import TYPE_CHECKING, Any

import pytest

from cnes_domain.billing.core.commands import (
    ConsumeCapacityCommand,
    ConsumeReservationCommand,
    ReleaseCapacityCommand,
    ReleaseReservationCommand,
)
from cnes_domain.billing.core.errors import (
    EntitlementDenied,
    IdempotencyConflict,
    PermanentBillingError,
    QuotaExceeded,
)
from cnes_domain.billing.core.models import ReservationStatus, RunAuthorization, SubscriptionStatus
from cnes_infra.billing.core.keys import capacity_usage_key
from packages.cnes_infra.tests.billing.billing_factories import NOW
from packages.cnes_infra.tests.billing.quota_support import (
    ACCOUNT,
    HASH_B,
    RESERVATION_TTL,
    make_analytics_command,
    make_capacity_command,
    make_quota_snapshot,
    make_reserve_command,
)

if TYPE_CHECKING:
    from packages.cnes_infra.tests.contracts.quota_ledger_subject import QuotaSubject

RUN = "res-run-01"
USAGE = "USAGE"
CAPACITY = "CAPACITY"
RUN_SCAN = ("consumed_runs", "run_reserved_scan_bytes", "run_committed_scan_bytes")
SETTLED_SCAN = ("run_reserved_scan_bytes", "run_consumed_scan_bytes", "run_committed_scan_bytes")
LATER = timedelta(minutes=16)


def reserve_run(subject: QuotaSubject, **changes: Any) -> RunAuthorization:
    command = make_reserve_command(**changes)
    expires_at = subject.clock.now() + RESERVATION_TTL
    return subject.quota.reserve_and_create_run(replace(command, expires_at=expires_at))


def release_run(subject: QuotaSubject, reason: str = "run_canceled") -> None:
    subject.quota.release(ReleaseReservationCommand(ACCOUNT, RUN, subject.clock.now(), reason))


def counters(
    subject: QuotaSubject, names: tuple[str, ...], sort_key: str = USAGE
) -> tuple[int, ...]:
    view = subject.observe()
    return tuple(view.counter(sort_key, name) for name in names)


def status_of(subject: QuotaSubject, reservation_id: str) -> str:
    return subject.observe().reservation(reservation_id)["status"]


def _case_reserva_de_run_cria_reserva_contadores_e_companion(subject: QuotaSubject) -> None:
    authorization = reserve_run(subject, deployment_max_concurrency=3)
    assert (authorization.max_concurrency, authorization.budget_reservation_id) == (3, RUN)
    view = subject.observe()
    reservation = view.reservation(RUN)
    stored = (
        reservation["status"],
        reservation["consumed_runs"],
        reservation["reserved_scan_bytes"],
    )
    assert stored == ("reserved", 1, 1_000)
    assert counters(subject, RUN_SCAN) == (1, 1_000, 1_000)
    assert view.event_types() == ["quota.reserved"]
    assert view.companions["run-01"]["authorization"]["max_concurrency"] == 3


def _case_replay_de_run_devolve_a_autorizacao_gravada(subject: QuotaSubject) -> None:
    first = reserve_run(subject)
    subject.clock.advance(timedelta(seconds=30))
    assert reserve_run(subject) == first
    assert counters(subject, RUN_SCAN) == (1, 1_000, 1_000)
    assert list(subject.observe().reservations) == [RUN]


def _case_replay_com_outro_hash_e_conflito_de_idempotencia(subject: QuotaSubject) -> None:
    reserve_run(subject)
    with pytest.raises(IdempotencyConflict, match="key=req-01"):
        reserve_run(subject, request_hash=HASH_B)
    assert counters(subject, RUN_SCAN) == (1, 1_000, 1_000)


def _case_idempotencia_vencida_e_regravada_por_cas(subject: QuotaSubject) -> None:
    reserve_run(subject)
    subject.clock.advance(timedelta(days=1))
    authorization = reserve_run(subject, run_id="run-02", request_hash=HASH_B)
    assert authorization.budget_reservation_id == "res-run-02"
    assert counters(subject, ("consumed_runs",)) == (2,)
    assert len(subject.observe().idempotency) == 1
    assert reserve_run(subject, run_id="run-02", request_hash=HASH_B) == authorization


def _case_replay_de_reserva_liberada_e_recusado(subject: QuotaSubject) -> None:
    reserve_run(subject)
    release_run(subject)
    with pytest.raises(PermanentBillingError, match="quota_reservation_released"):
        reserve_run(subject)


def _case_limite_de_runs_do_periodo_recusa_a_reserva(subject: QuotaSubject) -> None:
    snapshot = make_quota_snapshot(max_runs_per_period=2)
    reserve_run(subject, snapshot=snapshot)
    reserve_run(subject, snapshot=snapshot, run_id="run-02", idempotency_key="req-02")
    assert counters(subject, ("consumed_runs",)) == (2,)
    with pytest.raises(QuotaExceeded, match="reason=max_runs_per_period_exceeded limit=2"):
        reserve_run(subject, snapshot=snapshot, run_id="run-03", idempotency_key="req-03")
    assert counters(subject, ("consumed_runs",)) == (2,)
    assert list(subject.observe().reservations) == [RUN, "res-run-02"]


def _case_versao_do_snapshot_alterada_recusa_a_reserva(subject: QuotaSubject) -> None:
    subject.seed_snapshot(entitlement_version=2)
    with pytest.raises(EntitlementDenied, match="reason=snapshot_changed"):
        reserve_run(subject)
    view = subject.observe()
    assert (view.reservations, view.companions, view.events) == ({}, {}, ())


def _case_status_do_snapshot_alterado_recusa_a_reserva_analitica(subject: QuotaSubject) -> None:
    subject.seed_snapshot(subscription_status=SubscriptionStatus.PAST_DUE)
    with pytest.raises(EntitlementDenied, match="reason=snapshot_changed"):
        subject.quota.reserve_analytics(make_analytics_command())
    assert subject.observe().reservations == {}


def _case_colisao_de_reserva_e_conflito_permanente(subject: QuotaSubject) -> None:
    reserve_run(subject)
    with pytest.raises(PermanentBillingError, match="quota_reservation_conflict"):
        reserve_run(subject, idempotency_key="req-02")
    assert counters(subject, RUN_SCAN) == (1, 1_000, 1_000)


def _case_reserva_analitica_respeita_o_budget_de_scan(subject: QuotaSubject) -> None:
    snapshot = make_quota_snapshot(athena_scan_budget_bytes=2_000)
    authorization = subject.quota.reserve_analytics(make_analytics_command(snapshot))
    assert (authorization.max_scan_bytes, authorization.budget_reservation_id) == (
        1_000,
        "res-query-01",
    )
    second = make_analytics_command(snapshot, query_id="query-02", idempotency_key="aq-02")
    subject.quota.reserve_analytics(second)
    names = ("analytics_reserved_scan_bytes", "analytics_committed_scan_bytes")
    assert counters(subject, names) == (2_000, 2_000)
    third = make_analytics_command(snapshot, query_id="query-03", idempotency_key="aq-03")
    with pytest.raises(QuotaExceeded, match="reason=athena_scan_budget_exceeded limit=2000"):
        subject.quota.reserve_analytics(third)
    assert counters(subject, names) == (2_000, 2_000)
    assert list(subject.observe().reservations) == ["res-query-01", "res-query-02"]


def _case_capacidade_ocupa_um_slot_e_o_replay_le_a_reserva_atual(subject: QuotaSubject) -> None:
    reservation = subject.quota.reserve_capacity(make_capacity_command())
    assert counters(subject, ("agent_count",), CAPACITY) == (1,)
    consume = ConsumeCapacityCommand(ACCOUNT, reservation.reservation_id, NOW)
    assert subject.quota.consume_capacity(consume).status is ReservationStatus.CONSUMED
    assert subject.quota.consume_capacity(consume).status is ReservationStatus.CONSUMED
    replayed = subject.quota.reserve_capacity(make_capacity_command())
    assert replayed == replace(reservation, status=ReservationStatus.CONSUMED)
    assert counters(subject, ("agent_count",), CAPACITY) == (1,)
    assert subject.observe().event_types() == ["quota.consumed", "quota.reserved"]


def _case_capacidade_no_limite_recusa_a_reserva(subject: QuotaSubject) -> None:
    subject.quota.reserve_capacity(make_capacity_command(limit=1))
    second = make_capacity_command(limit=1, resource_id="agent-02", idempotency_key="cap-02")
    with pytest.raises(QuotaExceeded, match="reason=max_agents_exceeded limit=1"):
        subject.quota.reserve_capacity(second)
    assert counters(subject, ("agent_count",), CAPACITY) == (1,)


def _case_capacidade_sem_contador_semeado_e_negada(subject: QuotaSubject) -> None:
    subject.delete(capacity_usage_key(ACCOUNT))
    with pytest.raises(EntitlementDenied, match="reason=capacity_not_seeded"):
        subject.quota.reserve_capacity(make_capacity_command())
    assert subject.observe().reservations == {}


def _case_consumo_liquida_o_scan_medido_uma_vez(subject: QuotaSubject) -> None:
    reserve_run(subject)
    command = ConsumeReservationCommand(ACCOUNT, RUN, 700, NOW)
    consumed = subject.quota.consume(command)
    settled = (consumed.status, consumed.reserved_scan_bytes, consumed.consumed_scan_bytes)
    assert settled == (ReservationStatus.CONSUMED, 0, 700)
    assert subject.quota.consume(replace(command, actual_scan_bytes=900)) == consumed
    assert counters(subject, ("consumed_runs", *SETTLED_SCAN)) == (1, 0, 700, 700)
    assert subject.observe().event("quota.consumed")["actual_scan_bytes"] == 700


def _case_consumo_apos_liberacao_ainda_contabiliza(subject: QuotaSubject) -> None:
    reserve_run(subject)
    release_run(subject)
    consumed = subject.quota.consume(ConsumeReservationCommand(ACCOUNT, RUN, 500, NOW))
    assert (consumed.status, consumed.consumed_scan_bytes) == (ReservationStatus.CONSUMED, 500)
    assert counters(subject, SETTLED_SCAN) == (0, 500, 500)
    assert subject.observe().event_types() == ["quota.consumed", "quota.released", "quota.reserved"]


def _case_liberacao_devolve_o_scan_e_mantem_o_run_consumido(subject: QuotaSubject) -> None:
    reserve_run(subject)
    command = ReleaseReservationCommand(ACCOUNT, RUN, NOW, "run_canceled")
    released = subject.quota.release(command)
    kept = (released.status, released.reserved_scan_bytes, released.consumed_runs)
    assert kept == (ReservationStatus.RELEASED, 0, 1)
    assert subject.quota.release(command) == released
    assert counters(subject, RUN_SCAN) == (1, 0, 0)
    assert subject.observe().event("quota.released")["reason_code"] == "run_canceled"


def _case_capacidade_liberada_devolve_o_slot_uma_vez(subject: QuotaSubject) -> None:
    reservation = subject.quota.reserve_capacity(make_capacity_command())
    release = ReleaseCapacityCommand(ACCOUNT, reservation.reservation_id, NOW, "agent_absent")
    assert subject.quota.release_capacity(release).status is ReservationStatus.RELEASED
    assert subject.quota.release_capacity(release).status is ReservationStatus.RELEASED
    assert counters(subject, ("agent_count",), CAPACITY) == (0,)
    consume = ConsumeCapacityCommand(ACCOUNT, reservation.reservation_id, NOW)
    with pytest.raises(PermanentBillingError, match="capacity_reservation_released"):
        subject.quota.consume_capacity(consume)
    assert subject.observe().event("quota.released")["reason_code"] == "agent_absent"


RESERVE_RUNNERS = (
    _case_reserva_de_run_cria_reserva_contadores_e_companion,
    _case_replay_de_run_devolve_a_autorizacao_gravada,
    _case_replay_com_outro_hash_e_conflito_de_idempotencia,
    _case_idempotencia_vencida_e_regravada_por_cas,
    _case_replay_de_reserva_liberada_e_recusado,
    _case_limite_de_runs_do_periodo_recusa_a_reserva,
    _case_versao_do_snapshot_alterada_recusa_a_reserva,
    _case_status_do_snapshot_alterado_recusa_a_reserva_analitica,
    _case_colisao_de_reserva_e_conflito_permanente,
    _case_reserva_analitica_respeita_o_budget_de_scan,
    _case_capacidade_ocupa_um_slot_e_o_replay_le_a_reserva_atual,
    _case_capacidade_no_limite_recusa_a_reserva,
    _case_capacidade_sem_contador_semeado_e_negada,
    _case_consumo_liquida_o_scan_medido_uma_vez,
    _case_consumo_apos_liberacao_ainda_contabiliza,
    _case_liberacao_devolve_o_scan_e_mantem_o_run_consumido,
    _case_capacidade_liberada_devolve_o_slot_uma_vez,
)
