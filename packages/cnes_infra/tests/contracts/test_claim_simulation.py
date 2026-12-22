"""Simulação de claims com falhas combinadas; semente e volume vêm do ambiente (nightly.d/73)."""

from __future__ import annotations

import os
import re
from typing import TYPE_CHECKING

import boto3

from cnes_domain.control_plane.errors import ControlPlaneErrorCode as ErrorCode
from cnes_domain.control_plane.errors import LeaseLost
from cnes_infra.control_plane import dynamodb_claims
from packages.cnes_infra.tests.contracts.claim_simulation import explore, run, scenario

if TYPE_CHECKING:
    from datetime import datetime
    from typing import Any

    import pytest

SEED = int(os.environ.get("CLAIM_SIMULATION_SEED", "0"))
SEQUENCES = int(os.environ.get("CLAIM_SIMULATION_SEQUENCES", "14"))
LENGTH = int(os.environ.get("CLAIM_SIMULATION_LENGTH", "40"))
_COMBINED = (
    "reclaim.job",
    "reclaim.unit",
    "stale.job",
    "stale.unit",
    "lost.job.complete",
    "lost.unit.commit",
    "cas_lost.job",
    "cas_lost.unit",
    "job.renew",
    "job.complete",
    "job.fail",
    "job.cancel",
    "unit.commit",
    "unit.fail",
    "redelivery",
)


def test_invariantes_sobrevivem_as_falhas_combinadas() -> None:
    seen, report = explore(SEED, SEQUENCES, LENGTH)

    assert report is None, report
    assert [name for name in _COMBINED if not seen[name]] == []


def test_mesma_semente_produz_o_mesmo_trace() -> None:
    client = boto3.client("dynamodb", region_name="us-east-1")

    first = run(client, scenario(SEED, 1, LENGTH))
    second = run(client, scenario(SEED, 1, LENGTH))

    assert first.trace
    assert first.trace == second.trace
    assert first.trace != run(client, scenario(SEED, 2, LENGTH)).trace


def _sem_fence(entity: Any, owner: str, now: datetime) -> None:
    if entity.lease_owner != owner or entity.lease_until is None or entity.lease_until <= now:
        raise LeaseLost(ErrorCode.JOB_OWNER_LOST)


def _job_sem_fence(job: Any, owner: str, fence: int, now: datetime) -> None:
    _sem_fence(job, owner, now)


def _unidade_sem_fence(unit: Any, command: Any, now: datetime) -> None:
    _sem_fence(unit, command.owner, now)


def test_lease_aceito_sem_fence_e_achado_e_reproduzido_pela_semente(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(dynamodb_claims, "validate_job_fence", _job_sem_fence)
    monkeypatch.setattr(dynamodb_claims, "validate_unit_fence", _unidade_sem_fence)

    report = str(explore(SEED, SEQUENCES, LENGTH)[1])

    found = re.match(r"claim_simulation_seed=(\d+) index=(\d+) .* token_velho_aceito:", report)
    assert found, report
    client = boto3.client("dynamodb", region_name="us-east-1")
    replayed = run(client, scenario(int(found[1]), int(found[2]), LENGTH))
    assert str(replayed.violation).startswith("token_velho_aceito:")
