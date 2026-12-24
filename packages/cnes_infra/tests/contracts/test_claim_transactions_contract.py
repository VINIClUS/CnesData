"""Contrato das transações de claim: adapter DynamoDB (moto) e fake em memória."""

from __future__ import annotations

from contextlib import contextmanager
from dataclasses import FrozenInstanceError
from typing import TYPE_CHECKING, Any
from unittest.mock import patch

import pytest

from packages.cnes_infra.tests.contracts.claim_case import ClaimCase, NoFaults
from packages.cnes_infra.tests.contracts.claim_race_cases import RACE_CASES
from packages.cnes_infra.tests.contracts.claim_transactions_contract import (
    claim_transactions_cases,
)
from packages.cnes_infra.tests.contracts.claim_transactions_moto import moto_subject
from packages.cnes_infra.tests.contracts.claim_transactions_mutants import (
    MUTANTS,
    RACE_MUTANTS,
)
from packages.cnes_infra.tests.contracts.clock import _NOW, MutableClock
from packages.cnes_infra.tests.contracts.test_contract_harness import FakeControlPlane

if TYPE_CHECKING:
    from collections.abc import Iterator

    from packages.cnes_infra.tests.contracts.claim_case import ClaimFaults
    from packages.cnes_infra.tests.contracts.claim_transactions_moto import MotoSubject
    from packages.cnes_infra.tests.contracts.claim_transactions_mutants import Mutant

_CATALOG = claim_transactions_cases()


@pytest.fixture
def no_sleep(monkeypatch: pytest.MonkeyPatch) -> list[float]:
    delays: list[float] = []
    monkeypatch.setattr("cnes_infra.control_plane_store.dynamodb_claims.sleep", delays.append)
    return delays


@pytest.fixture
def moto(no_sleep: list[float]) -> Iterator[MotoSubject]:
    with moto_subject() as subject:
        yield subject


@pytest.mark.parametrize("case", _CATALOG, ids=lambda case: case.name)
def test_adapter_dynamodb_conforme_ao_contrato(case: ClaimCase, moto: MotoSubject) -> None:
    adapter, clock, faults = moto
    case.run(adapter, clock, faults)
    assert faults.client.armed == []


@pytest.mark.parametrize("case", _CATALOG, ids=lambda case: case.name)
def test_fake_em_memoria_conforme_ao_contrato(case: ClaimCase) -> None:
    clock = MutableClock(_NOW)
    case.run(FakeControlPlane(clock), clock, NoFaults())


@pytest.mark.parametrize("case", RACE_CASES, ids=lambda case: case.name)
def test_adapter_dynamodb_recusa_desfecho_de_concorrente(
    case: ClaimCase, moto: MotoSubject
) -> None:
    case.run(*moto)
    assert moto[2].client.competitors == []


@pytest.mark.parametrize("case", RACE_CASES, ids=lambda case: case.name)
def test_fake_em_memoria_recusa_desfecho_de_concorrente(case: ClaimCase) -> None:
    clock = MutableClock(_NOW)
    case.run(FakeControlPlane(clock), clock, NoFaults())


@pytest.mark.parametrize("loosened", [0, 1], ids=["qualquer_desfecho", "so_o_evento"])
@pytest.mark.parametrize("case", RACE_CASES, ids=lambda case: case.name)
def test_replay_frouxo_e_morto_pelo_caso_de_concorrencia(case: ClaimCase, loosened: int) -> None:
    mutant = RACE_MUTANTS[case.name][loosened]
    with _subject(mutant.target) as (adapter, clock, faults), mutant.install(adapter):
        with pytest.raises(pytest.fail.Exception):
            case.run(adapter, clock, faults)


def test_transacao_em_progresso_aguarda_antes_de_repetir(
    moto: MotoSubject, no_sleep: list[float]
) -> None:
    case = next(item for item in _CATALOG if item.name.endswith("transacao_em_progresso"))
    case.run(*moto)
    assert no_sleep == [5]


def test_catalogo_e_estavel_e_congelado() -> None:
    assert claim_transactions_cases() == _CATALOG
    assert len({case.name for case in _CATALOG}) == len(_CATALOG)
    with pytest.raises(FrozenInstanceError):
        _CATALOG[0].name = "alterado"  # type: ignore[misc]


def test_rejeita_adapter_sem_a_porta() -> None:
    clock = MutableClock(_NOW)
    with pytest.raises(AssertionError, match=f"case={_CATALOG[0].name}"):
        _CATALOG[0].run(object(), clock, NoFaults())


@contextmanager
def _subject(target: str) -> Iterator[tuple[Any, MutableClock, ClaimFaults]]:
    if target == "memory":
        clock = MutableClock(_NOW)
        yield FakeControlPlane(clock), clock, NoFaults()
        return
    with patch("cnes_infra.control_plane_store.dynamodb_claims.sleep"), moto_subject() as subject:
        yield subject


def _killed_by(mutant: Mutant) -> set[str]:
    killed: set[str] = set()
    for case in _CATALOG:
        with _subject(mutant.target) as (adapter, clock, faults), mutant.install(adapter):
            try:
                case.run(adapter, clock, faults)
            except AssertionError:
                killed.add(case.name)
    return killed


@pytest.mark.parametrize("case", _CATALOG, ids=lambda case: case.name)
def test_mutante_do_caso_so_e_morto_por_ele(case: ClaimCase) -> None:
    assert _killed_by(MUTANTS[case.name]) == {case.name}


def test_todo_caso_tem_um_mutante() -> None:
    assert set(MUTANTS) == {case.name for case in _CATALOG}


def test_mutantes_de_producao_trocam_passos_do_claim_transactions() -> None:
    production = {name for name, mutant in MUTANTS.items() if mutant.target != "memory"}
    assert production == {
        "full_antigo_sem_marcador_nao_regride_a_cabeca",
        "claim_de_unidade_recusa_dispatch_terminal",
        "conclusao_reconhece_transacao_ja_aplicada",
        "conclusao_reconhece_resposta_perdida",
        "falha_de_job_reconhece_escrita_ja_aplicada",
        "falha_de_unidade_reconhece_escrita_ja_aplicada",
        "commit_repete_apos_transacao_em_progresso",
        "commit_reconhece_resposta_perdida",
        "commit_reconhece_transacao_ja_aplicada",
    }
