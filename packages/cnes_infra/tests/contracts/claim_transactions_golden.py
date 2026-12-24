"""Golden das escritas DynamoDB dos cenários de claim: mesmos itens, chaves e condições.

Regenerar: uv run python -m packages.cnes_infra.tests.contracts.claim_transactions_golden
"""

from __future__ import annotations

import json
import sys
from hashlib import sha256
from pathlib import Path
from typing import TYPE_CHECKING, Any, Final
from unittest.mock import patch

from packages.cnes_infra.tests.contracts.claim_transactions_contract import (
    claim_transactions_cases,
)
from packages.cnes_infra.tests.contracts.claim_transactions_moto import moto_subject
from packages.cnes_infra.tests.contracts.control_plane_raw_contract import (
    _case_delta_completion_cas,
    _case_delta_completion_rejects_marker,
    _case_raw_registration_state,
)
from packages.cnes_infra.tests.control_plane.test_raw_registration_adapters import (
    _case_guarded_rejection_loses_to_full,
    _case_recovery_full_becomes_head,
    _case_rejection_loses_to_full,
)

if TYPE_CHECKING:
    from collections.abc import Callable

    type Scenario = Callable[[Any, Any, Any], None]

GOLDEN: Final = Path(__file__).with_name("claim_transactions_golden.json")
_RAW: Final = (
    _case_raw_registration_state,
    _case_delta_completion_cas,
    _case_delta_completion_rejects_marker,
    _case_rejection_loses_to_full,
    _case_guarded_rejection_loses_to_full,
    _case_recovery_full_becomes_head,
)


def _raw(case: Callable[[Any, Any], None]) -> Scenario:
    return lambda adapter, clock, _: case(adapter, clock)


def scenarios() -> dict[str, Scenario]:
    """Returns: Cenários de claim e de registro RAW pelo nome."""
    named = {case.name: case.run for case in claim_transactions_cases()}
    return named | {f"raw{case.__name__}": _raw(case) for case in _RAW}


def record(scenario: Scenario) -> list[dict[str, Any]]:
    """Returns: Escritas enviadas ao DynamoDB pelo cenário, em ordem."""
    with patch("cnes_infra.control_plane_store.dynamodb_claims.sleep"), moto_subject() as subject:
        scenario(*subject)
        return subject[2].client.writes


def digest(writes: list[dict[str, Any]]) -> str:
    """Returns: sha256 canônico das escritas."""
    return sha256(json.dumps(writes, sort_keys=True).encode()).hexdigest()


def main(dump: str | None = None) -> None:
    """Grava o golden e, se pedido, o dump completo das escritas."""
    writes = {name: record(scenario) for name, scenario in scenarios().items()}
    golden = {name: digest(items) for name, items in writes.items()}
    GOLDEN.write_text(json.dumps(golden, indent=2, sort_keys=True) + "\n")
    if dump is not None:
        Path(dump).write_text(json.dumps(writes, indent=1, sort_keys=True))


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else None)
