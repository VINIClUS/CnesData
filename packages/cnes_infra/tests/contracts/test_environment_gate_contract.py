"""Contrato do gate de ambiente: transições puras, adapter DynamoDB e frame do canary (moto)."""

from __future__ import annotations

from dataclasses import FrozenInstanceError, fields, replace
from datetime import timedelta
from typing import TYPE_CHECKING, Any

import boto3
import pytest
from moto import mock_aws

from cnes_domain.environment_gate.gate import (
    EnvironmentGateState,
    PermitHolder,
    PromotionFence,
    UnitPermit,
)
from cnes_domain.kernel.types import TenantId
from cnes_infra.aws.mode_canary_dispatch import start_request_sha256
from cnes_infra.control_plane_store.dynamodb_adapter import DynamoDBControlPlane
from packages.cnes_infra.tests.contracts.environment_gate_contract import (
    CANARY,
    ENV,
    EVIDENCE_FIELDS,
    NOW,
    PROJECTED_FIELDS,
    EnvironmentGateCase,
    environment_gate_cases,
)
from packages.cnes_infra.tests.contracts.environment_gate_memory import MemoryEnvironmentGate
from packages.cnes_infra.tests.contracts.environment_gate_moto import (
    FrameEnvironmentGate,
    frame_dispatch,
    semaphore_item,
)
from packages.cnes_infra.tests.contracts.environment_gate_mutants import MUTANTS, mutant_gate
from packages.cnes_infra.tests.control_plane.test_dynamodb_adapter import _TABLE_NAME, _create_table

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator

    type _Subject = tuple[Any, Callable[[UnitPermit], None]]

_CATALOG = environment_gate_cases()


@pytest.fixture
def dynamodb_client() -> Iterator[Any]:
    with mock_aws():
        client = boto3.client("dynamodb", region_name="us-east-1")
        _create_table(client)
        yield client


def _seed(client: Any) -> Callable[[UnitPermit], None]:
    return lambda permit: client.put_item(TableName=_TABLE_NAME, Item=semaphore_item(permit))


@pytest.fixture
def dynamodb_subject(dynamodb_client: Any) -> _Subject:
    return DynamoDBControlPlane(dynamodb_client, _TABLE_NAME, lambda: NOW), _seed(dynamodb_client)


@pytest.fixture
def frame_subject(
    dynamodb_client: Any,
) -> tuple[FrameEnvironmentGate, Callable[[UnitPermit], None]]:
    return FrameEnvironmentGate(dynamodb_client, _TABLE_NAME, NOW), _seed(dynamodb_client)


@pytest.mark.parametrize("case", _CATALOG, ids=lambda case: case.name)
def test_transicoes_puras_conformes_ao_contrato(case: EnvironmentGateCase) -> None:
    gate = MemoryEnvironmentGate(ENV)

    case.run(gate, gate.seed)


@pytest.mark.parametrize("case", _CATALOG, ids=lambda case: case.name)
def test_adapter_dynamodb_conforme_ao_contrato(
    case: EnvironmentGateCase, dynamodb_subject: _Subject
) -> None:
    case.run(*dynamodb_subject)


@pytest.mark.parametrize("case", _CATALOG, ids=lambda case: case.name)
def test_frame_do_canary_conforme_ao_contrato(
    case: EnvironmentGateCase, frame_subject: _Subject
) -> None:
    case.run(*frame_subject)


def test_frame_codifica_acquire_nativo_bind_e_renew(frame_subject: _Subject) -> None:
    gate, seed = frame_subject
    case = next(
        item for item in _CATALOG if item.name == "acquire_nativo_do_canary_com_fence_fechado"
    )

    case.run(gate, seed)

    assert gate.routed == {"acquire": 2, "bind": 1, "renew": 1}
    assert start_request_sha256(frame_dispatch(CANARY)) == CANARY.request_sha256


def _killed_by(mutation: str) -> set[str]:
    killed: set[str] = set()
    for case in _CATALOG:
        gate = mutant_gate(ENV, mutation)
        try:
            case.run(gate, gate.seed)
        except AssertionError:
            killed.add(case.name)
    return killed


@pytest.mark.parametrize("case", _CATALOG, ids=lambda case: case.name)
def test_mutante_do_caso_so_e_morto_por_ele(case: EnvironmentGateCase) -> None:
    assert _killed_by(case.name) == {case.name}


def test_todo_caso_tem_um_mutante() -> None:
    assert set(MUTANTS) == {case.name for case in _CATALOG}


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
    case = _CATALOG[0]

    with pytest.raises(AssertionError, match=f"case={case.name}"):
        case.run(object(), lambda permit: None)


def test_catalogo_e_estavel_e_congelado() -> None:
    assert environment_gate_cases() == _CATALOG
    assert len({case.name for case in _CATALOG}) == len(_CATALOG)
    with pytest.raises(FrozenInstanceError):
        _CATALOG[0].name = "alterado"  # type: ignore[misc]
