"""Regras puras de lease e fence e o token de commit das transações de claim."""

import pytest

from cnes_domain.control_plane.errors import LeaseLost
from cnes_infra.control_plane._claim_actions import (
    commit_request_token,
    validate_unit_fence,
)
from packages.cnes_infra.tests.contracts.clock import _NOW, _commit_command, _event, _unit

_TABLE_NAME = "cnesdata-control-plane"


def test_token_de_commit_diferencia_tabelas() -> None:
    command = _commit_command("a" * 16, "worker-a", 1)
    event = _event("unit-completed")

    token = commit_request_token(_TABLE_NAME, command, event)

    assert commit_request_token("another-control-plane", command, event) != token


def test_token_de_commit_nao_colide_com_separador_em_identificadores() -> None:
    command = _commit_command("a" * 16, "worker-a", 1).model_copy(update={"unit_id": "a"})
    first = commit_request_token(_TABLE_NAME, command, _event("b\x1fc"))
    colliding = command.model_copy(update={"unit_id": "a\x1fb"})
    second = commit_request_token(_TABLE_NAME, colliding, _event("c"))

    assert second != first


def test_validador_rejeita_lease_corrompido_sem_prazo() -> None:
    unit = _unit("unit-a").model_copy(
        update={
            "state": "LEASED",
            "fencing_token": 1,
            "dispatch_id": "a" * 16,
            "lease_owner": "worker-a",
            "lease_until": None,
        }
    )
    command = _commit_command("a" * 16, "worker-a", 1)
    with pytest.raises(LeaseLost, match="unit_lease_expired"):
        validate_unit_fence(unit, command, _NOW)
