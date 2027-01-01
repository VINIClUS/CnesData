"""Liberações capturadas, consumo atrasado e provas recusadas entre duas versões."""

from __future__ import annotations

import pytest

from cnes_domain.environment_gate import ConsumeExecutionAttempt
from tests.integration.gate_versions._harness import (
    DIRECTIONS,
    LATER,
    NOVEMBER,
    OCTOBER,
    OTHER,
    ROOT,
    RUN,
    Peer,
    Shared,
    send,
)

pytestmark = pytest.mark.dynamodb_local


def _refused(shared: Shared) -> tuple[int, str]:
    """Recusa marcada pela versão nova, com outro dispatch contado no mesmo mês."""
    other = ConsumeExecutionAttempt("prod", "2026-10", OTHER, OCTOBER)
    shared.control.consume_execution_attempt(other)
    token = int(send(shared.new, OCTOBER))
    shared.new.call("refuse", LATER, run=RUN)
    return token, shared.semaphore()["holder_dispatch_id"]


@pytest.mark.parametrize("baseline", ["pre_848"])
def test_dois_reconciliadores_novos_com_o_mesmo_snapshot_devolvem_uma_vez(shared: Shared) -> None:
    _refused(shared)
    rival = Peer(ROOT, shared.table, shared.endpoint)
    try:
        for reconciler in (shared.new, rival):
            assert reconciler.call("snapshot", LATER) == {"captured": True, "refund": True}

        assert shared.new.call("replay", NOVEMBER) is True
        assert rival.call("replay", NOVEMBER) is False
        assert shared.new.call("replay", NOVEMBER) is False
    finally:
        rival.close()

    assert not shared.held()
    assert shared.month("2026-10") == (1, {OTHER})


@pytest.mark.parametrize("baseline", ["pre_848"])
@pytest.mark.parametrize("first", ["new", "old"])
def test_reconciliadores_de_versoes_diferentes_com_o_mesmo_snapshot(
    shared: Shared, first: str
) -> None:
    _, dispatch_id = _refused(shared)
    assert shared.new.call("snapshot", LATER) == {"captured": True, "refund": True}
    assert shared.old.call("snapshot", LATER) == {"captured": True, "refund": False}
    second = "old" if first == "new" else "new"

    assert getattr(shared, first).call("replay", NOVEMBER) is True
    assert getattr(shared, second).call("replay", NOVEMBER) is False

    refunded = (1, {OTHER})
    assert not shared.held()
    assert shared.month("2026-10") == (refunded if first == "new" else (2, {OTHER, dispatch_id}))


@pytest.mark.parametrize("baseline", ["pre_837"])
def test_versao_sem_a_marca_nao_captura_liberacao_da_recusa(shared: Shared) -> None:
    _refused(shared)

    assert shared.old.call("snapshot", NOVEMBER) == {"captured": False, "refund": False}

    assert shared.held()
    assert shared.month("2026-10")[0] == 2


@pytest.mark.parametrize("baseline", ["pre_848"])
def test_consumo_atrasado_da_versao_nova_com_token_devolvido_nao_conta(shared: Shared) -> None:
    token, dispatch_id = _refused(shared)
    shared.new.call("reconcile", LATER)

    status = shared.new.call("consume", LATER, dispatch_id=dispatch_id, token=token)

    assert status == "refunded"
    assert shared.month("2026-10") == (1, {OTHER})


def test_consumo_atrasado_da_versao_antiga_conta_de_novo_sem_segunda_devolucao(
    shared: Shared,
) -> None:
    token, dispatch_id = _refused(shared)
    shared.new.call("snapshot", LATER)
    assert shared.new.call("replay", LATER) is True

    assert shared.old.call("consume", LATER, dispatch_id=dispatch_id, token=token) == "counted"
    assert shared.new.call("replay", LATER) is False
    shared.new.call("reconcile", LATER)

    assert shared.month("2026-10") == (2, {OTHER, dispatch_id})
    late = shared.new.call("consume", LATER, dispatch_id=dispatch_id, token=token)
    assert late == "already_counted"


@DIRECTIONS
@pytest.mark.parametrize(
    "proof",
    [{"ref": "exec-z"}, {"ref": "exec-a", "request": "f" * 64}],
    ids=["outra_execucao", "outro_request"],
)
def test_terminal_que_nao_prova_o_permit_o_mantem(
    shared: Shared, writer: str, reader: str, proof: dict[str, str]
) -> None:
    sender, other = getattr(shared, writer), getattr(shared, reader)
    send(sender, OCTOBER)
    sender.call("bind", OCTOBER, run=RUN, ref="exec-a")
    before = shared.semaphore()

    other.call("reconcile", NOVEMBER, presence="TERMINAL", **proof)

    assert shared.semaphore() == before


@DIRECTIONS
def test_terminal_de_dispatch_nao_reivindicado_mantem_o_permit(
    shared: Shared, writer: str, reader: str
) -> None:
    getattr(shared, writer).call("admit", OCTOBER, run=RUN)
    before = shared.semaphore()

    getattr(shared, reader).call("reconcile", LATER, presence="TERMINAL", ref="exec-a")

    assert shared.semaphore() == before


@DIRECTIONS
def test_liberacao_capturada_antes_da_reentrada_nao_solta_o_permit(
    shared: Shared, writer: str, reader: str
) -> None:
    sender, other = getattr(shared, writer), getattr(shared, reader)
    admission = sender.call("admit", OCTOBER, run=RUN)
    assert other.call("snapshot", OCTOBER)["captured"]
    assert sender.call("admit", LATER, run=RUN) == admission

    assert other.call("replay", LATER) is False

    assert shared.held()
