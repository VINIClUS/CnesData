"""StartExecution recusado: o coordenador libera o ambiente e retoma na geração seguinte."""

from __future__ import annotations

from typing import TYPE_CHECKING, cast

import pytest

from apps.data_processor.tests.orchestration.test_coordinator import (
    _NOW,
    _RUN_ID,
    _TENANT,
    _FakeObjectStore,
    _full_manifests,
    _MutableClock,
    _seed,
    _stored_dispatch,
)
from cnes_domain.control_plane.enums import DispatchOutcome, DispatchState
from cnes_domain.environment_gate.gate import PermitHolder
from cnes_domain.environment_gate.ports import DeferralReason, UnitAdmission
from cnes_domain.execution.ports import ExecutionCallbacks, ExecutionPolicyConfig
from cnes_domain.kernel.types import TenantId
from cnes_domain.orchestration.dispatch_admission import (
    AdmissionDependencies,
    EnvironmentAdmission,
)
from cnes_infra.executor.step_functions import (
    ProcessorExecutionUnavailable,
    StepFunctionsExecutionProbe,
    StepFunctionsExecutor,
)
from data_processor.orchestration.coordinator import (
    CoordinatorDependencies,
    PipelineCoordinator,
    allow_execution,
    noop_execution_started,
)
from data_processor.orchestration.publisher import DatasetPublisher
from packages.cnes_infra.tests.aws_backend import open_dynamodb_plane
from packages.cnes_infra.tests.step_functions_refusal import (
    START_REFUSALS,
    STATE_MACHINE_ARN,
    RefusedOnceClient,
)

if TYPE_CHECKING:
    from collections.abc import Iterator

    from botocore.client import BaseClient

    from cnes_infra.control_plane_store.dynamodb_adapter import DynamoDBControlPlane

_RIVAL = PermitHolder(TenantId("999999"), "other-run", "00000000000000ff", 1, "b" * 64)


@pytest.fixture
def adapter() -> Iterator[DynamoDBControlPlane]:
    with open_dynamodb_plane(_MutableClock(_NOW).now) as control_plane:
        yield control_plane


def _coordinator(
    adapter: DynamoDBControlPlane, client: RefusedOnceClient
) -> tuple[PipelineCoordinator, EnvironmentAdmission]:
    sfn = cast("BaseClient", client)
    probe = StepFunctionsExecutionProbe(sfn, STATE_MACHINE_ARN)
    admission = EnvironmentAdmission(AdmissionDependencies(adapter, probe, adapter), "prod", 3600)
    dependencies = CoordinatorDependencies(
        control_plane=adapter,
        executor=StepFunctionsExecutor(sfn, STATE_MACHINE_ARN),
        publisher=DatasetPublisher(store=_FakeObjectStore(), control_plane=adapter),
        clock=_MutableClock(_NOW).now,
    )
    callbacks = ExecutionCallbacks(allow_execution, noop_execution_started)
    execution = ExecutionPolicyConfig(2, 3600, callbacks, admission)
    return PipelineCoordinator(dependencies, execution), admission


@pytest.mark.parametrize("code", START_REFUSALS)
def test_recusa_definitiva_libera_o_ambiente_para_outro_tenant(
    adapter: DynamoDBControlPlane, code: str
) -> None:
    coordinator, admission = _coordinator(adapter, RefusedOnceClient(code))
    _seed(adapter, manifests=_full_manifests())

    with pytest.raises(ProcessorExecutionUnavailable, match=code):
        coordinator.resume(_TENANT, _RUN_ID)

    assert isinstance(admission.admit(_RIVAL, _NOW), UnitAdmission)
    assert _stored_dispatch(adapter).terminal_outcome is DispatchOutcome.FAILED


@pytest.mark.parametrize("code", START_REFUSALS)
def test_retomada_apos_recusa_inicia_a_geracao_seguinte(
    adapter: DynamoDBControlPlane, code: str
) -> None:
    client = RefusedOnceClient(code)
    coordinator, _admission = _coordinator(adapter, client)
    _seed(adapter, manifests=_full_manifests())
    with pytest.raises(ProcessorExecutionUnavailable, match=code):
        coordinator.resume(_TENANT, _RUN_ID)

    resumed = coordinator.resume(_TENANT, _RUN_ID)

    current = _stored_dispatch(adapter)
    assert (current.generation, current.state) == (2, DispatchState.STARTED)
    assert resumed.execution_ref == current.execution_ref
    assert client.starts[1:] == [current.dispatch_id]


@pytest.mark.parametrize("code", START_REFUSALS)
def test_recusa_depois_de_reenvio_do_boto3_mantem_o_permit(
    adapter: DynamoDBControlPlane, code: str
) -> None:
    coordinator, _admission = _coordinator(adapter, RefusedOnceClient(code, retries=1))
    _seed(adapter, manifests=_full_manifests())
    with pytest.raises(ProcessorExecutionUnavailable, match=code):
        coordinator.resume(_TENANT, _RUN_ID)

    assert coordinator.resume(_TENANT, _RUN_ID).deferred is DeferralReason.PERMIT_HELD
    assert _stored_dispatch(adapter).state is DispatchState.STARTING
