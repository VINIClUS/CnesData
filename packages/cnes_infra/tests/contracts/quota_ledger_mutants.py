"""Um mutante por caso do contrato do livro de cota: defeito plausível que só aquele caso mata."""

from __future__ import annotations

import importlib
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any, Final

from cnes_domain.billing.core.errors import IdempotencyConflict
from cnes_domain.billing.core.models import CapacityKind, ReservationStatus
from cnes_infra.billing.core.keys import EDGE_AGENT_SCOPE, run_billing_key
from cnes_infra.control_plane.dynamodb_keys import key_component
from packages.cnes_infra.tests.contracts.quota_ledger_mutants_wire import (
    drop,
    fail_check,
    on_transaction,
    raise_ceiling,
    rename_reason,
    set_counter,
    without_clause,
    zero_delta,
)

if TYPE_CHECKING:
    from collections.abc import Callable

    import pytest

    from packages.cnes_infra.tests.contracts.quota_ledger_subject import QuotaSubject

    type Apply = Callable[[QuotaSubject, pytest.MonkeyPatch], None]
    type Factory = Callable[[QuotaSubject, Any], Any]

RUN: Final = "cnes_infra.billing.quota.dynamodb_quota"
CAPACITY: Final = "cnes_infra.billing.quota.dynamodb_quota_capacity"
SETTLEMENT: Final = "cnes_infra.billing.quota.dynamodb_quota_settlement"
RECOVERY: Final = "cnes_infra.billing.quota.dynamodb_quota_recovery"
BILLING: Final = "cnes_infra.control_plane_store.dynamodb_billing"
REVOCATION_UNITS: Final = "cnes_infra.billing.revocation.dynamodb_revocation_units"
CAPACITY_COUNTERS: Final = "cnes_infra.billing.quota.dynamodb_quota_counters"
ACTIONS: Final = "cnes_infra.billing.quota.dynamodb_quota_actions"
RUNS_CLASS: Final = "RunReservations"
CAPACITY_CLASS: Final = "CapacityReservations"
SETTLEMENT_CLASS: Final = "ReservationSettlement"
_RUN_SCOPE: Final = "billing.quota.run"
_FAR: Final = datetime.max.replace(tzinfo=UTC)
_RESERVE_RUN: Final = frozenset({"Put:RUN", "Put:QUOTARESERVATION", "Put:IDEMPOTENCYRECORD"})
_ENTITLEMENT: Final = "ConditionCheck:ENTITLEMENT"
_AGENT_PROOF: Final = f"IDEMPOTENCY#{key_component(EDGE_AGENT_SCOPE)}#"


def _patch(module: str, attribute: str, factory: Factory) -> Apply:
    def apply(subject: QuotaSubject, patch: pytest.MonkeyPatch) -> None:
        owner_name, _, name = attribute.rpartition(".")
        owner: Any = importlib.import_module(module)
        owner = getattr(owner, owner_name) if owner_name else owner
        patch.setattr(owner, name, factory(subject, getattr(owner, name)))

    return apply


def _transition(**changes: Any) -> Any:
    settlement = importlib.import_module(SETTLEMENT)
    return settlement.ReservationTransition(**changes)


def _ignores_deployment(_subject: QuotaSubject, _original: Any) -> Any:
    def concurrency(command: Any) -> int:
        plan = command.snapshot.quotas.max_concurrency
        limits = [command.request.requested_concurrency]
        return min(limits if plan is None else [*limits, plan])

    return concurrency


def _restamped(subject: QuotaSubject, original: Any) -> Any:
    return lambda stored: replace(original(stored), authorized_at=subject.clock.now())


def _hash_ignored(scope: str) -> Factory:
    def factory(_subject: QuotaSubject, original: Any) -> Any:
        def read(client: Any, table: str, query: Any) -> Any:
            try:
                return original(client, table, query)
            except IdempotencyConflict:
                if query.identity[1] != scope:
                    raise
                stale = original(client, table, replace(query, now=_FAR))
                return type(stale)(stale.expired, None)

        return read

    return factory


def _overwrites_nothing(_subject: QuotaSubject, original: Any) -> Any:
    return lambda table, record, result, _expired: original(table, record, result, None)


def _never_present(_subject: QuotaSubject, _original: Any) -> Any:
    return lambda _client, _table, _keys: False


def _released_accepted(_subject: QuotaSubject, _original: Any) -> Any:
    return lambda _self, _account, _reservation_id: None


def _recorded_replay(_subject: QuotaSubject, _original: Any) -> Any:
    decode = importlib.import_module(CAPACITY).decode_capacity_result
    return lambda _self, stored: decode(stored)


def _consume_resettles(_subject: QuotaSubject, _original: Any) -> Any:
    def consume(self: Any, command: Any) -> Any:
        change = _transition(
            target=ReservationStatus.CONSUMED,
            at=command.consumed_at,
            actual_scan_bytes=command.actual_scan_bytes,
        )
        return self._settle(command.billing_account_id, command.reservation_id, lambda _r: change)

    return consume


def _consume_skips_released(_subject: QuotaSubject, _original: Any) -> Any:
    def consume(self: Any, command: Any) -> Any:
        change = _transition(
            target=ReservationStatus.CONSUMED,
            at=command.consumed_at,
            actual_scan_bytes=command.actual_scan_bytes,
        )

        def decide(reservation: Any) -> Any:
            return change if reservation.status is ReservationStatus.RESERVED else None

        return self._settle(command.billing_account_id, command.reservation_id, decide)

    return consume


def _release_returns_run(_subject: QuotaSubject, _original: Any) -> Any:
    def release(self: Any, command: Any) -> Any:
        change = _transition(
            target=ReservationStatus.RELEASED,
            at=command.released_at,
            release_run=True,
            reason_code=command.reason_code,
        )

        def decide(reservation: Any) -> Any:
            return change if reservation.status is ReservationStatus.RESERVED else None

        return self._settle(command.billing_account_id, command.reservation_id, decide)

    return release


def _released_consumable(_subject: QuotaSubject, _original: Any) -> Any:
    return lambda current, target: current.status is target


def _any_agent(_subject: QuotaSubject, original: Any) -> Any:
    def claimable(reservation: Any, owner: Any, claim: Any, at: datetime) -> bool:
        if claim.kind is CapacityKind.AGENT:
            claim = replace(claim, resource_id=reservation.resource_id)
        return original(reservation, owner, claim, at)

    return claimable


def _never_expires(_subject: QuotaSubject, original: Any) -> Any:
    def claimable(reservation: Any, owner: Any, claim: Any, at: datetime) -> bool:
        moment = reservation.created_at if claim.kind is CapacityKind.TENANT else at
        return original(reservation, owner, claim, moment)

    return claimable


def _binding_ignored(_subject: QuotaSubject, _original: Any) -> Any:
    return lambda state, _command: state


def _grace_ignored(_subject: QuotaSubject, original: Any) -> Any:
    return lambda snapshot, now: original(replace(snapshot, grace_until=now), now)


def _cursorless(subject: QuotaSubject, _patch: pytest.MonkeyPatch) -> None:
    def response(name: str, _request: Any, sent: Any) -> Any:
        if name != "query" or "LastEvaluatedKey" not in sent:
            return sent
        return {key: value for key, value in sent.items() if key != "LastEvaluatedKey"}

    subject.wire.mutation = replace(subject.wire.mutation, response=response)


def _tx(when: set[str], edit: Any, unless: frozenset[str] = frozenset()) -> Apply:
    return on_transaction(frozenset(when), unless, edit)


def _renewal_doubled(_subject: QuotaSubject, patch: pytest.MonkeyPatch) -> None:
    recovery = importlib.import_module(RECOVERY)
    patch.setattr(recovery, "RESERVATION_LEASE_RENEWAL", timedelta(minutes=30))


def _cancel_ignored(_subject: QuotaSubject, _original: Any) -> Any:
    codec = importlib.import_module("cnes_infra.control_plane.dynamodb_codec")
    billing = importlib.import_module(BILLING)

    def checks(self: Any, dispatch_item: Any) -> Any:
        dispatch = codec.decode_model(dispatch_item, billing.RunDispatch)
        item = self._get_item(run_billing_key(dispatch.tenant_id, dispatch.run_id))
        return [codec.check_action(self._table_name, item)]

    return checks


def _mirror_without_cas(_subject: QuotaSubject, original: Any) -> Any:
    actions: Any = importlib.import_module(ACTIONS)

    class _WithoutCas:
        def __init__(self, stored: Any) -> None:
            self._stored = stored

        def __getattr__(self, name: str) -> Any:
            return getattr(self._stored, name)

        def replace(self, table_name: str, updated: Any) -> Any:
            if updated.execution_status == self._stored.state.execution_status:
                return self._stored.replace(table_name, updated)
            encoded = actions.encode_run_billing_state(updated)
            return actions.put_action(table_name, encoded, None)

    return lambda item: _WithoutCas(original(item))


def _tenant_proof_as_agent(_subject: QuotaSubject, original: Any) -> Any:
    def key(reservation: Any, tenant_id: Any) -> Any:
        return original(replace(reservation, kind=CapacityKind.AGENT), tenant_id)

    return key


def _weak_capacity_read(_subject: QuotaSubject, original: Any) -> Any:
    return lambda client, table, key, _strong: original(client, table, key, False)


_RESERVATIONS = frozenset({"Put:IDEMPOTENCYRECORD", "Put:DATASETVERSION"})
_CONSUME = drop("Put:QUOTARESERVATION", "Update:USAGE")

MUTANTS: Final[dict[str, Apply]] = {
    "reserva_de_run_cria_reserva_contadores_e_companion": _patch(
        RUN, "_run_concurrency", _ignores_deployment
    ),
    "replay_de_run_devolve_a_autorizacao_gravada": _patch(RUN, "decode_run_result", _restamped),
    "replay_com_outro_hash_e_conflito_de_idempotencia": _patch(
        RUN, "read_replay", _hash_ignored(_RUN_SCOPE)
    ),
    "idempotencia_vencida_e_regravada_por_cas": _patch(RUN, "idempotency_put", _overwrites_nothing),
    "replay_de_reserva_liberada_e_recusado": _patch(
        RUN, f"{RUNS_CLASS}._reject_released", _released_accepted
    ),
    "limite_de_runs_do_periodo_recusa_a_reserva": _tx(
        {"Update:USAGE"}, raise_ceiling("consumed_runs")
    ),
    "versao_do_snapshot_alterada_recusa_a_reserva": _tx(
        set(_RESERVE_RUN), without_clause("entitlement_version = :version", ":version")
    ),
    "status_do_snapshot_alterado_recusa_a_reserva_analitica": _tx(
        {_ENTITLEMENT}, without_clause("subscription_status = :status", ":status")
    ),
    "colisao_de_reserva_e_conflito_permanente": _patch(RUN, "any_present", _never_present),
    "reserva_analitica_respeita_o_budget_de_scan": _tx(
        {"Update:USAGE"}, raise_ceiling("analytics_committed_scan_bytes")
    ),
    "capacidade_ocupa_um_slot_e_o_replay_le_a_reserva_atual": _patch(
        CAPACITY, f"{CAPACITY_CLASS}._replayed", _recorded_replay
    ),
    "capacidade_no_limite_recusa_a_reserva": _tx({"Update:CAPACITY"}, raise_ceiling("agent_count")),
    "capacidade_sem_contador_semeado_e_negada": _tx(
        {"Update:CAPACITY", "Put:CAPACITYRESERVATION"},
        without_clause("attribute_exists(#guard)", None),
    ),
    "consumo_liquida_o_scan_medido_uma_vez": _patch(
        SETTLEMENT, f"{SETTLEMENT_CLASS}.consume", _consume_resettles
    ),
    "consumo_apos_liberacao_ainda_contabiliza": _patch(
        SETTLEMENT, f"{SETTLEMENT_CLASS}.consume", _consume_skips_released
    ),
    "liberacao_devolve_o_scan_e_mantem_o_run_consumido": _patch(
        SETTLEMENT, f"{SETTLEMENT_CLASS}.release", _release_returns_run
    ),
    "capacidade_liberada_devolve_o_slot_uma_vez": _patch(
        CAPACITY, "_decided", _released_consumable
    ),
    "publicacao_consome_a_reserva_na_mesma_transacao": _tx({"Put:DATASETVERSION"}, _CONSUME),
    "publicacao_negada_libera_a_reserva_na_mesma_transacao": _tx(
        {"Put:RUN", "Put:QUOTARESERVATION"}, _CONSUME, _RESERVATIONS
    ),
    "agente_edge_consome_a_reserva_de_capacidade": _tx(
        {"Put:AGENT", "Put:CAPACITYRESERVATION"}, drop("Put:OUTBOXEVENT")
    ),
    "agente_edge_recusa_reserva_de_outro_agente": _patch(ACTIONS, "_claimable", _any_agent),
    "tenant_faturado_consome_a_reserva_de_tenant": _tx(
        {"Put:TENANT"}, drop("Put:CAPACITYRESERVATION")
    ),
    "tenant_faturado_recusa_reserva_vencida": _patch(ACTIONS, "_claimable", _never_expires),
    "run_vencido_ausente_libera_e_devolve_o_run": _tx(
        {"ConditionCheck:RUN", "Update:USAGE"}, zero_delta("Update:USAGE", "consumed_runs")
    ),
    "run_vencido_terminal_e_consumido": _tx(
        {"ConditionCheck:RUN", "Update:USAGE"}, fail_check("ConditionCheck:RUN")
    ),
    "run_vencido_ativo_renova_a_reserva": _renewal_doubled,
    "reserva_analitica_vencida_e_liberada": _tx(
        {"Put:OUTBOXEVENT"}, rename_reason("reservation_expired")
    ),
    "capacidade_vencida_com_recurso_e_consumida": _tx(
        {"Put:CAPACITYRESERVATION", "ConditionCheck:IDEMPOTENCY"},
        fail_check("ConditionCheck:IDEMPOTENCY", _AGENT_PROOF),
    ),
    "capacidade_vencida_sem_recurso_e_liberada": _tx(
        {"Put:OUTBOXEVENT"}, rename_reason("resource_absent")
    ),
    "reconciliacao_pagina_pelo_cursor": _cursorless,
    "run_sem_medicao_cria_run_e_companion": _tx(
        {"Put:RUNBILLINGSTATE", "Put:IDEMPOTENCYRECORD"},
        drop("Put:OUTBOXEVENT"),
        frozenset({"Put:QUOTARESERVATION"}),
    ),
    "vinculo_de_execucao_regrava_o_companion": _patch(
        "cnes_infra.control_plane_store.dynamodb_billing",
        "apply_execution_binding",
        _binding_ignored,
    ),
    "revogacao_cerca_o_companion": _tx(
        {"Put:RUN", "Put:RUNBILLINGSTATE"},
        drop("Put:RUNBILLINGSTATE"),
        frozenset({"Put:IDEMPOTENCYRECORD"}),
    ),
    "agente_sem_reserva_conta_na_conta_ou_no_pendente": _tx(
        {"Put:AGENT", "Update:CAPACITY"}, zero_delta("Update:CAPACITY", "agent_count")
    ),
    "tenant_novo_transfere_o_pendente_para_a_conta": _tx(
        {"Put:TENANT", "Update:CAPACITY"}, zero_delta("Update:CAPACITY", "agent_count")
    ),
    "conta_nova_semeia_a_capacidade_com_o_pendente": _tx(
        {"Put:BILLINGACCOUNT"}, set_counter("Put:BILLINGUSAGE", "agent_count", 0)
    ),
    "snapshot_vencido_recusa_a_reserva_de_run": _tx(
        set(_RESERVE_RUN), without_clause("valid_until > :now", ":now")
    ),
    "carencia_vencida_e_periodo_encerrado_recusam_a_reserva": _patch(
        RUN, "require_commit_access", _grace_ignored
    ),
    "replay_analitico_devolve_a_autorizacao_gravada": _patch(
        RUN, "decode_analytics_result", _restamped
    ),
    "capacidade_com_outro_hash_e_conflito_de_idempotencia": _patch(
        CAPACITY, "read_replay", _hash_ignored("billing.quota.capacity")
    ),
    "capacidade_apos_vencer_a_idempotencia_colide": _patch(CAPACITY, "any_present", _never_present),
    "publicacao_recusa_snapshot_alterado_na_transacao": _tx(
        {"Put:DATASETVERSION"}, drop(_ENTITLEMENT)
    ),
    "agente_edge_recusa_snapshot_alterado": _tx({"Put:AGENT"}, drop(_ENTITLEMENT)),
    "tenant_faturado_recusa_snapshot_alterado_na_transacao": _tx(
        {"Put:TENANT"}, drop(_ENTITLEMENT)
    ),
    "claim_de_run_com_cancelamento_solicitado_e_negado": _patch(
        BILLING, "DynamoBillingMixin._claim_billing_checks", _cancel_ignored
    ),
    "revogacao_espelha_o_dispatch_no_companion_por_cas": _patch(
        REVOCATION_UNITS, "stored_companion", _mirror_without_cas
    ),
    "reserva_de_tenant_vencida_com_prova_e_consumida": _patch(
        RECOVERY, "_capacity_proof_key", _tenant_proof_as_agent
    ),
    "leitura_de_capacidade_devolve_o_contador_com_leitura_forte": _patch(
        CAPACITY_COUNTERS, "get_item", _weak_capacity_read
    ),
}


def apply_mutant(case_name: str, subject: QuotaSubject, patch: pytest.MonkeyPatch) -> None:
    """Aplica ao sujeito o defeito do mutante do caso (wire ou função do ledger)."""
    MUTANTS[case_name](subject, patch)
