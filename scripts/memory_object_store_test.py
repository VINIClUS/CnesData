"""Testes de scripts/memory_object_store.py contra o contrato compartilhado."""

from datetime import UTC, datetime

import pytest

from packages.cnes_infra.tests.contracts.clock import MutableClock
from packages.cnes_infra.tests.contracts.object_store_contract import (
    ObjectStoreCase,
    object_store_cases,
)
from scripts.memory_object_store import InMemoryObjectStore


@pytest.mark.parametrize("case", object_store_cases(), ids=lambda case: case.name)
def test_contrato_compartilhado_de_object_store(case: ObjectStoreCase):
    case.run(InMemoryObjectStore(), MutableClock(datetime(2026, 1, 15, tzinfo=UTC)))


def test_promote_de_origem_ausente_falha():
    with pytest.raises(FileNotFoundError):
        InMemoryObjectStore().promote("staging/x", "raw/x", "0" * 64)
