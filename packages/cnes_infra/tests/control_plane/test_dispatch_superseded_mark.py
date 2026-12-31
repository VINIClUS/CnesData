"""A marca de recusa no semáforo não muda quando a run reserva outras gerações."""

from datetime import timedelta

import pytest

from cnes_domain.control_plane.commands import (
    FinishRunDispatch,
    RefuseRunDispatchStart,
    ReserveRunDispatch,
)
from cnes_domain.control_plane.enums import DispatchOutcome
from cnes_domain.environment_gate.gate import REFUSED_START_STATE
from packages.cnes_infra.tests.control_plane.test_dynamodb_promotion_snapshot import (
    NOW,
    seed,
)
from packages.cnes_infra.tests.control_plane.test_dynamodb_promotion_snapshot import (
    ddb as dynamodb_fixture,
)

ddb = dynamodb_fixture


def _identity(dispatch):
    return {
        "tenant_id": dispatch.tenant_id,
        "run_id": dispatch.run_id,
        "dispatch_id": dispatch.dispatch_id,
    }


def _reserve(adapter, dispatch, days):
    return adapter.reserve_run_dispatch(
        ReserveRunDispatch(
            tenant_id=dispatch.tenant_id,
            run_id=dispatch.run_id,
            wave_id=dispatch.wave_id,
            unit_ids=dispatch.unit_ids,
            now=NOW + timedelta(days=days),
            lease_seconds=300,
        )
    )


@pytest.mark.parametrize(
    ("refused", "outcome", "start_state"),
    [
        (True, DispatchOutcome.FAILED, REFUSED_START_STATE),
        (True, DispatchOutcome.CANCELED, REFUSED_START_STATE),
        (False, DispatchOutcome.CANCELED, "STARTING"),
    ],
    ids=["recusado", "recusado_e_revogado", "compensado"],
)
def test_semaforo_guarda_a_prova_por_varias_geracoes(ddb, refused, outcome, start_state):
    adapter, _ = ddb
    dispatch, _, _, claim, command = seed(adapter)
    identity = _identity(dispatch)
    assert adapter.claim_run_dispatch_start(command) is not None
    if refused:
        refusal = RefuseRunDispatchStart(**identity, claim=claim, refused_at=NOW)
        assert adapter.refuse_run_dispatch_start(refusal)
    adapter.finish_run_dispatch(
        FinishRunDispatch(**identity, outcome=outcome, finished_at=NOW, claim=claim)
    )
    original = adapter.observe_environment_gate("prod").permit

    for generation in (2, 3, 4):
        assert _reserve(adapter, dispatch, generation).generation == generation

    assert original.start_state == start_state
    assert adapter.observe_environment_gate("prod").permit == original
