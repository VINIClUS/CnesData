"""Diferencial aleatório do gate; semente e volume vêm do ambiente (nightly.d/71)."""

from __future__ import annotations

import os
from typing import TYPE_CHECKING

import boto3
import pytest
from moto import mock_aws

from cnes_domain.control_plane.environment_gate import (
    AcquireUnitPermit,
    BindUnitPermit,
    ClosePromotionFence,
    RenewUnitPermit,
    ReopenPromotionFence,
)
from packages.cnes_infra.tests.contracts.environment_gate_contract import (
    ENV,
    HOLDER,
    LATER,
    NOW,
    PROMOTION,
)
from packages.cnes_infra.tests.contracts.environment_gate_differential import (
    DifferentialSubjects,
    diverges,
    explore,
    sequence,
    shrink,
)
from packages.cnes_infra.tests.contracts.environment_gate_mutants import mutant_gate
from packages.cnes_infra.tests.control_plane.test_dynamodb_adapter import _TABLE_NAME, _create_table

if TYPE_CHECKING:
    from collections.abc import Iterator

SEED = int(os.environ.get("GATE_DIFFERENTIAL_SEED", "0"))
SEQUENCES = int(os.environ.get("GATE_DIFFERENTIAL_SEQUENCES", "2"))
LENGTH = int(os.environ.get("GATE_DIFFERENTIAL_LENGTH", "12"))


@pytest.fixture
def subjects() -> Iterator[DifferentialSubjects]:
    with mock_aws():
        plane = boto3.client("dynamodb", region_name="us-east-1")
        frame = boto3.client("dynamodb", region_name="us-east-2")
        _create_table(plane)
        _create_table(frame)
        yield DifferentialSubjects.over((plane, _TABLE_NAME), (frame, _TABLE_NAME))


def test_puro_adapter_e_frame_nao_divergem(subjects: DifferentialSubjects) -> None:
    report = explore(subjects, SEED, SEQUENCES, LENGTH)

    assert report is None, report


def test_sequencia_e_deterministica_pela_semente_e_indice() -> None:
    primeira = sequence(7, 3, LENGTH)
    segunda = sequence(7, 3, LENGTH)

    assert primeira == segunda
    assert primeira != sequence(7, 4, LENGTH)


def test_divergencia_de_um_mutante_e_reduzida_ao_minimo(subjects: DifferentialSubjects) -> None:
    mutated = subjects.with_memory(lambda: mutant_gate(ENV, "renew_e_condicional_no_token"))
    acquire = ("acquire_unit_permit", AcquireUnitPermit(ENV, HOLDER, NOW, 300))
    stale_renew = ("renew_unit_permit", RenewUnitPermit(ENV, 2, LATER, 600))
    steps = (
        acquire,
        ("close_promotion_fence", ClosePromotionFence(ENV, PROMOTION, NOW)),
        ("bind_unit_permit", BindUnitPermit(ENV, 1, "exec-1", NOW)),
        stale_renew,
        ("reopen_promotion_fence", ReopenPromotionFence(ENV, PROMOTION, LATER)),
    )

    minimal = shrink(mutated, steps)

    assert minimal == (acquire, stale_renew)
    assert str(diverges(mutated, minimal)).startswith("step=1 results=(True, False, False)")
    assert diverges(subjects, steps) is None
