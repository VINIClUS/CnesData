"""Catálogo do contrato de claims: jobs e unidades protegidos por lease, fence e replay."""

from __future__ import annotations

from typing import TYPE_CHECKING

from packages.cnes_infra.tests.contracts.claim_job_cases import JOB_CASES
from packages.cnes_infra.tests.contracts.claim_unit_cases import UNIT_CASES

if TYPE_CHECKING:
    from packages.cnes_infra.tests.contracts.claim_case import ClaimCase


def claim_transactions_cases() -> tuple[ClaimCase, ...]:
    """Retorna o catálogo estável dos cenários de claim."""
    return (*JOB_CASES, *UNIT_CASES)
