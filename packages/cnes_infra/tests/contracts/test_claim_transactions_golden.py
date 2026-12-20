"""As escritas DynamoDB dos cenários de claim batem com o golden congelado."""

from __future__ import annotations

import json

import pytest

from packages.cnes_infra.tests.contracts.claim_transactions_golden import (
    GOLDEN,
    digest,
    record,
    scenarios,
)

_GOLDEN = json.loads(GOLDEN.read_text())
_SCENARIOS = scenarios()


def test_golden_cobre_todos_os_cenarios() -> None:
    assert set(_GOLDEN) == set(_SCENARIOS)


@pytest.mark.parametrize("name", sorted(_SCENARIOS))
def test_escritas_do_cenario_batem_com_o_golden(name: str) -> None:
    assert digest(record(_SCENARIOS[name])) == _GOLDEN[name]
