"""Semáforo e tentativas mensais operados por duas versões do código na mesma tabela."""

from __future__ import annotations

import pytest

from cnes_domain.environment_gate import ConsumeExecutionAttempt
from cnes_infra.control_plane_store.dynamodb_environment_gate import attempts_key
from tests.integration.gate_versions._harness import (
    DIRECTIONS,
    LATER,
    NEXT_DAY,
    NOVEMBER,
    OCTOBER,
    OTHER,
    RUN,
    Shared,
    assert_held_against,
    send,
)

pytestmark = pytest.mark.dynamodb_local


def test_versoes_carregadas_sao_as_esperadas(shared: Shared, baseline: str) -> None:
    assert shared.new.traits == {"compensates": True, "refunds": True}
    assert shared.old.traits == {"compensates": baseline == "pre_848", "refunds": False}


@DIRECTIONS
def test_permit_de_uma_versao_so_sai_com_execucao_encerrada(
    shared: Shared, writer: str, reader: str
) -> None:
    sender, other = getattr(shared, writer), getattr(shared, reader)
    send(sender, OCTOBER)
    assert_held_against(other, shared, NEXT_DAY)

    sender.call("bind", OCTOBER, run=RUN, ref="exec-a")
    other.call("reconcile", LATER, presence="RUNNING", ref="exec-a")
    assert_held_against(other, shared, NEXT_DAY)

    other.call("reconcile", NOVEMBER, presence="TERMINAL", ref="exec-a")
    released = shared.semaphore()
    assert not shared.held()
    sender.call("reconcile", NOVEMBER, presence="TERMINAL", ref="exec-a")
    assert shared.semaphore() == released
    assert shared.month("2026-10")[0] == 1
    assert shared.month("2026-11") == (0, set())


@DIRECTIONS
def test_reserva_cancelada_por_uma_versao_nao_e_mais_enviada_pela_outra(
    shared: Shared, writer: str, reader: str
) -> None:
    sender, other = getattr(shared, writer), getattr(shared, reader)
    admission = sender.call("admit", OCTOBER, run=RUN)

    other.call("reconcile", LATER)

    assert not shared.held()
    assert sender.call("claim", LATER, run=RUN, **admission) == "deferred"
    assert shared.month("2026-10")[0] == 1


def test_recusa_da_versao_nova_volta_ao_mes_contado_uma_vez(shared: Shared) -> None:
    other = ConsumeExecutionAttempt("prod", "2026-10", OTHER, OCTOBER)
    shared.control.consume_execution_attempt(other)
    token = send(shared.new, OCTOBER)
    shared.new.call("refuse", LATER, run=RUN)
    assert shared.semaphore()["attempt_period"] == "2026-10"

    shared.new.call("reconcile", NOVEMBER)
    shared.old.call("reconcile", NOVEMBER)
    shared.new.call("reconcile", NOVEMBER)

    assert not shared.held()
    assert shared.month("2026-10") == (1, {OTHER})
    assert shared.month("2026-11") == (0, set())
    assert shared.item(attempts_key("prod", "2026-10"))["refunded_token"] == token


@pytest.mark.parametrize("baseline", ["pre_837"])
def test_rollback_antes_das_recusas_retem_o_permit_marcado(shared: Shared) -> None:
    send(shared.new, OCTOBER)
    shared.new.call("refuse", LATER, run=RUN)

    assert_held_against(shared.old, shared, NEXT_DAY)
    assert shared.old.call("admit", NOVEMBER, run=RUN) == {"deferred": "permit_held"}
    assert shared.semaphore()["start_state"] == "REFUSED"
    assert shared.month("2026-10")[0] == 1

    shared.new.call("reconcile", NOVEMBER)
    shared.old.call("reconcile", NOVEMBER)

    assert not shared.held()
    assert shared.month("2026-10") == (0, set())


@pytest.mark.parametrize("baseline", ["pre_848"])
@pytest.mark.parametrize("refuser", ["old", "new"])
def test_rollback_sem_devolucao_solta_sem_devolver_e_o_mes_antigo_nao_e_reusado(
    shared: Shared, refuser: str
) -> None:
    send(shared.new, OCTOBER)
    shared.new.call("refuse", LATER, run=RUN)

    shared.old.call("reconcile", LATER)
    shared.new.call("reconcile", NOVEMBER)

    assert not shared.held()
    assert shared.semaphore()["attempt_period"] == "2026-10"
    assert shared.month("2026-10")[0] == 1

    dispatch_id = shared.next_dispatch(NOVEMBER)
    send(shared.old, NOVEMBER)
    getattr(shared, refuser).call("refuse", NOVEMBER, run=RUN)
    shared.new.call("reconcile", NOVEMBER)

    refunded = refuser == "new"
    assert not shared.held()
    assert "attempt_period" not in shared.semaphore()
    assert shared.month("2026-10")[0] == 1
    assert shared.month("2026-11") == ((0, set()) if refunded else (1, {dispatch_id}))


@pytest.mark.parametrize("baseline", ["pre_848"])
def test_recusa_da_versao_antiga_e_solta_pela_nova_sem_devolver(shared: Shared) -> None:
    send(shared.old, OCTOBER)
    shared.old.call("refuse", LATER, run=RUN)
    assert "attempt_period" not in shared.semaphore()

    shared.new.call("reconcile", NOVEMBER)

    assert not shared.held()
    assert shared.month("2026-10")[0] == 1
    assert "refunded_token" not in shared.item(attempts_key("prod", "2026-10"))


@DIRECTIONS
def test_reentrada_depois_da_virada_devolve_so_o_mes_do_envio_recusado(
    shared: Shared, writer: str, reader: str
) -> None:
    first, second = getattr(shared, writer), getattr(shared, reader)
    admission = first.call("admit", OCTOBER, run=RUN)
    assert second.call("admit", NOVEMBER, run=RUN) == admission
    assert shared.new.call("claim", NOVEMBER, run=RUN, **admission) == "claimed"
    assert shared.month("2026-11")[0] == 1

    shared.new.call("refuse", NOVEMBER, run=RUN)
    shared.new.call("reconcile", NOVEMBER)
    shared.old.call("reconcile", NOVEMBER)

    assert not shared.held()
    assert shared.month("2026-10")[0] == 1
    assert shared.month("2026-11") == (0, set())


@pytest.mark.parametrize("baseline", ["pre_848"])
def test_mes_deixado_no_semaforo_leva_a_devolucao_ao_mes_antigo(shared: Shared) -> None:
    send(shared.new, OCTOBER)
    shared.new.call("refuse", LATER, run=RUN)
    shared.old.call("reconcile", LATER)
    counted = shared.month("2026-10")[1]

    dispatch_id = shared.next_dispatch(LATER)
    admission = shared.old.call("admit", LATER, run=RUN)
    assert shared.old.call("admit", NOVEMBER, run=RUN) == admission
    assert shared.old.call("claim", NOVEMBER, run=RUN, **admission) == "claimed"
    shared.old.call("refuse", NOVEMBER, run=RUN)
    shared.new.call("reconcile", NOVEMBER)

    assert not shared.held()
    assert shared.month("2026-10") == (1, counted)
    assert shared.month("2026-11") == (1, {dispatch_id})
