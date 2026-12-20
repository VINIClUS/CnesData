"""Contrato das transações de claim: adapter DynamoDB (moto) e fake em memória."""

from __future__ import annotations

from dataclasses import FrozenInstanceError
from typing import TYPE_CHECKING

import pytest

from packages.cnes_infra.tests.contracts.claim_case import ClaimCase, NoFaults
from packages.cnes_infra.tests.contracts.claim_transactions_contract import (
    claim_transactions_cases,
)
from packages.cnes_infra.tests.contracts.claim_transactions_moto import moto_subject
from packages.cnes_infra.tests.contracts.clock import _NOW, MutableClock
from packages.cnes_infra.tests.contracts.test_contract_harness import FakeControlPlane

if TYPE_CHECKING:
    from collections.abc import Iterator

    from packages.cnes_infra.tests.contracts.claim_transactions_moto import MotoSubject

_CATALOG = claim_transactions_cases()


@pytest.fixture
def no_sleep(monkeypatch: pytest.MonkeyPatch) -> list[float]:
    delays: list[float] = []
    monkeypatch.setattr("cnes_infra.control_plane.dynamodb_claims.sleep", delays.append)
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
