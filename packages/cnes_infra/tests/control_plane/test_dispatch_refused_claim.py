"""Reserva da geração seguinte preserva a prova de recusa do envio anterior."""

from datetime import timedelta

import pytest

from cnes_domain.control_plane.commands import FinishRunDispatch, ReserveRunDispatch
from cnes_domain.control_plane.enums import DispatchOutcome
from cnes_infra.control_plane.dynamodb_keys import dispatch_key, item_key
from packages.cnes_infra.tests.control_plane.test_dynamodb_adapter import _TABLE_NAME
from packages.cnes_infra.tests.control_plane.test_dynamodb_promotion_snapshot import (
    NOW,
    seed,
)
from packages.cnes_infra.tests.control_plane.test_dynamodb_promotion_snapshot import (
    ddb as dynamodb_fixture,
)

ddb = dynamodb_fixture


def _close_start(adapter, outcome):
    dispatch, _, _, claim, command = seed(adapter)
    assert adapter.claim_run_dispatch_start(command) is not None
    adapter.finish_run_dispatch(
        FinishRunDispatch(
            tenant_id=dispatch.tenant_id,
            run_id=dispatch.run_id,
            dispatch_id=dispatch.dispatch_id,
            outcome=outcome,
            finished_at=NOW,
            claim=claim,
        )
    )
    return dispatch, claim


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


def test_recusa_sobrevive_a_varias_geracoes_reservadas(ddb):
    adapter, _ = ddb
    dispatch, claim = _close_start(adapter, DispatchOutcome.FAILED)

    for generation in (2, 3, 4):
        reserved = _reserve(adapter, dispatch, generation)
        assert (reserved.generation, reserved.refused_claim) == (generation, claim)

    assert adapter.get_run_dispatch(dispatch.tenant_id, dispatch.run_id) == reserved


@pytest.mark.parametrize("outcome", [DispatchOutcome.CANCELED, DispatchOutcome.SUCCEEDED])
def test_fim_sem_recusa_nao_deixa_marca_na_geracao_seguinte(ddb, outcome):
    adapter, client = ddb
    dispatch, _ = _close_start(adapter, outcome)

    reserved = _reserve(adapter, dispatch, 1)

    assert (reserved.generation, reserved.refused_claim) == (2, None)
    key = item_key(*dispatch_key(dispatch.tenant_id, dispatch.run_id))
    item = client.client.get_item(TableName=_TABLE_NAME, Key=key)["Item"]
    assert "refused_claim" not in item["payload"]["S"]
