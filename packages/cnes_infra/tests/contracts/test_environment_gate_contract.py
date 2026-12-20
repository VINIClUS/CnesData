"""Contrato do gate de ambiente: transições puras do domínio e adapter DynamoDB (moto)."""

from __future__ import annotations

from dataclasses import FrozenInstanceError, fields, replace
from datetime import timedelta
from typing import TYPE_CHECKING, Any

import boto3
import pytest
from moto import mock_aws

from cnes_domain.control_plane.environment_gate import (
    EnvironmentGateState,
    PermitHolder,
    PromotionFence,
    UnitPermit,
)
from cnes_domain.types import TenantId
from cnes_infra.control_plane.dynamodb_adapter import DynamoDBControlPlane
from cnes_infra.control_plane.dynamodb_environment_gate import semaphore_key
from cnes_infra.control_plane.dynamodb_keys import item_key, timestamp
from packages.cnes_infra.tests.contracts.environment_gate_contract import (
    ENV,
    EVIDENCE_FIELDS,
    NOW,
    PROJECTED_FIELDS,
    EnvironmentGateCase,
    environment_gate_cases,
)
from packages.cnes_infra.tests.contracts.environment_gate_memory import MemoryEnvironmentGate
from packages.cnes_infra.tests.control_plane.test_dynamodb_adapter import _TABLE_NAME, _create_table

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator

    type _Subject = tuple[Any, Callable[[UnitPermit], None]]


def _semaphore_item(permit: UnitPermit) -> dict[str, Any]:
    holder = permit.holder
    texts = {
        "entity": "UNITSEMAPHORE",
        "holder_tenant_id": holder.tenant_id,
        "holder_run_id": holder.run_id,
        "holder_dispatch_id": holder.dispatch_id,
        "acquired_at": timestamp(permit.acquired_at),
        "lease_until": timestamp(permit.lease_until),
        "execution_ref": permit.execution_ref,
        "canary_promotion_id": permit.canary_promotion_id,
        "request_sha256": permit.request_sha256,
        "start_state": permit.start_state,
    }
    numbers = {
        "token": permit.token,
        "generation": permit.generation,
        "fence_version": permit.fence_version,
    }
    item: dict[str, Any] = item_key(*semaphore_key(permit.environment))
    item |= {name: {"S": value} for name, value in texts.items() if value is not None}
    item |= {name: {"N": str(value)} for name, value in numbers.items() if value is not None}
    return item


@pytest.fixture
def dynamodb_subject() -> Iterator[_Subject]:
    with mock_aws():
        client = boto3.client("dynamodb", region_name="us-east-1")
        _create_table(client)

        def seed(permit: UnitPermit) -> None:
            client.put_item(TableName=_TABLE_NAME, Item=_semaphore_item(permit))

        yield DynamoDBControlPlane(client, _TABLE_NAME, lambda: NOW), seed


@pytest.mark.parametrize("case", environment_gate_cases(), ids=lambda case: case.name)
def test_transicoes_puras_conformes_ao_contrato(case: EnvironmentGateCase) -> None:
    gate = MemoryEnvironmentGate(ENV)

    case.run(gate, gate.seed)


@pytest.mark.parametrize("case", environment_gate_cases(), ids=lambda case: case.name)
def test_adapter_dynamodb_conforme_ao_contrato(
    case: EnvironmentGateCase, dynamodb_subject: _Subject
) -> None:
    case.run(*dynamodb_subject)


def test_semente_do_adapter_e_lida_como_o_permit_gravado(dynamodb_subject: _Subject) -> None:
    gate, seed = dynamodb_subject
    holder = PermitHolder(TenantId("354130"), "run-03", "00000000000000ff")
    lease_until = NOW + timedelta(seconds=300)
    permit = UnitPermit(ENV, 7, holder, "exec-1", NOW, lease_until, "release-2026-10-11", 1)
    permit = replace(permit, request_sha256="a" * 64, start_state="STARTED", fence_version=3)

    seed(permit)

    assert gate.observe_environment_gate(ENV).permit == permit


def test_campos_fora_da_projecao_sao_evidencia_declarada() -> None:
    observed = {item.name for item in fields(EnvironmentGateState) if item.name != "fence"}
    observed |= {item.name for item in fields(PromotionFence)}

    assert observed - PROJECTED_FIELDS == EVIDENCE_FIELDS
    assert observed >= PROJECTED_FIELDS


def test_rejeita_adapter_sem_a_porta() -> None:
    case = environment_gate_cases()[0]

    with pytest.raises(AssertionError, match=f"case={case.name}"):
        case.run(object(), lambda permit: None)


def test_catalogo_e_estavel_e_congelado() -> None:
    catalog = environment_gate_cases()

    assert catalog == environment_gate_cases()
    assert len({case.name for case in catalog}) == len(catalog)
    with pytest.raises(FrozenInstanceError):
        catalog[0].name = "alterado"  # type: ignore[misc]
