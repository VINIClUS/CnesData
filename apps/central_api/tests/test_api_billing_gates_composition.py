"""Composição dos gates de billing da API: aws e serving."""

from __future__ import annotations

from datetime import UTC, datetime
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, cast
from unittest.mock import Mock, patch

import pytest

from central_api import composition
from central_api.composition import (
    api_billing_gates,
    entitled_serving_access,
)
from central_api.services.serving_access import LocalServingAccess
from central_api.services.serving_entitlement import EntitledServingAccess
from central_api.serving import S3SignedServingAccess
from cnes_domain.billing.core.models import BillingEnforcementMode
from cnes_domain.billing.core.shadow import NULL_SHADOW_OBSERVER, ShadowEntitlementObserver
from cnes_domain.kernel.types import TenantId
from cnes_domain.runtime.profiles import BillingMode
from cnes_infra.aws import AwsRuntimeSettings
from cnes_infra.aws.runtime import AwsProcessorCore
from cnes_infra.billing.catalog.dynamodb_catalog import DynamoBillingCatalog
from cnes_infra.billing.quota.dynamodb_quota_ledger import QuotaLedger
from cnes_infra.billing.settings.settings import BillingSettings
from cnes_infra.billing.wiring.enforcement import BillingGateResources

if TYPE_CHECKING:
    from cnes_infra.aws.runtime import AwsClients

if TYPE_CHECKING:
    from central_api.services.billing_gates import ApiBillingGates

TENANT = TenantId("354130")


def _clock() -> datetime:
    return datetime.now(UTC)


def _billing(mode: BillingMode, enforcement: BillingEnforcementMode) -> BillingSettings:
    return BillingSettings(mode, enforcement, 60)


def _resources() -> BillingGateResources:
    return BillingGateResources(_clock, 4, Mock(name="dynamodb"), "tabela")


def _aws_settings() -> AwsRuntimeSettings:
    return AwsRuntimeSettings.from_mapping(
        {
            "PROFILE": "aws",
            "AUTH_MODE": "oidc",
            "AWS_REGION": "us-east-1",
            "AWS_CONTROL_PLANE_TABLE": "tabela",
            "AWS_DATA_BUCKET": "dados",
            "AWS_AUDIT_BUCKET": "auditoria",
            "AWS_STATE_MACHINE_ARN": "arn:aws:states:us-east-1:000000000000:stateMachine:x",
            "AWS_PROCESSOR_CONTAINER_NAME": "processor",
            "AWS_AUDIT_RETENTION_DAYS": "365",
            "OIDC_ISSUER": "https://id.example.test",
            "OIDC_AUDIENCE": "cnesdata-dashboard",
        }
    )


def test_api_billing_gates_enforce_usa_catalogo_e_capacidade_dynamodb() -> None:
    billing = _billing(BillingMode.STRIPE, BillingEnforcementMode.ENFORCE)

    gates = api_billing_gates(billing, _resources())

    assert gates.mode is BillingMode.STRIPE
    assert isinstance(gates.accounts.catalog, DynamoBillingCatalog)
    assert isinstance(gates.capacity, QuotaLedger)
    assert gates.capacity is gates.gate._quotas


def test_api_billing_gates_shadow_nao_mede() -> None:
    billing = _billing(BillingMode.STRIPE, BillingEnforcementMode.SHADOW)

    gates = api_billing_gates(billing, _resources())

    assert gates.mode is BillingMode.DISABLED
    assert gates.accounts.catalog is None


def test_api_billing_gates_shadow_compoe_o_observador_do_gate() -> None:
    billing = _billing(BillingMode.STRIPE, BillingEnforcementMode.SHADOW)

    gates = api_billing_gates(billing, _resources())

    assert isinstance(gates.observer, ShadowEntitlementObserver)
    assert cast("Any", gates.gate)._observer is gates.observer


@pytest.mark.parametrize(
    ("mode", "enforcement"),
    [
        (BillingMode.STRIPE, BillingEnforcementMode.ENFORCE),
        (BillingMode.STRIPE, BillingEnforcementMode.OFF),
        (BillingMode.DISABLED, BillingEnforcementMode.OFF),
    ],
)
def test_api_billing_gates_fora_de_shadow_tem_observador_nulo(mode, enforcement) -> None:
    gates = api_billing_gates(_billing(mode, enforcement), _resources())

    assert gates.observer is NULL_SHADOW_OBSERVER


def test_api_billing_gates_disabled_nao_mede() -> None:
    billing = _billing(BillingMode.DISABLED, BillingEnforcementMode.OFF)

    gates = api_billing_gates(billing, BillingGateResources(_clock, 4))

    assert gates.mode is BillingMode.DISABLED
    assert gates.accounts.catalog is None
    assert gates.enforced is False


def test_entitled_serving_access_envolve_o_acesso_local() -> None:
    gates = api_billing_gates(
        _billing(BillingMode.DISABLED, BillingEnforcementMode.OFF),
        BillingGateResources(_clock, 4),
    )
    control_plane = Mock(name="control_plane")

    access = entitled_serving_access(control_plane, Mock(name="object_store"), gates)

    assert isinstance(access, EntitledServingAccess)
    assert isinstance(access._inner, LocalServingAccess)
    assert access._entitlement._gates is gates
    assert access._versions is control_plane


def test_runtime_aws_envolve_serving_assinado_com_gate() -> None:
    settings = _aws_settings()
    clients = SimpleNamespace(dynamodb=Mock(name="dynamodb"), s3=Mock(name="s3"))
    core = AwsProcessorCore(control_plane=Mock(), object_store=Mock())
    gates = api_billing_gates(
        _billing(BillingMode.DISABLED, BillingEnforcementMode.OFF),
        BillingGateResources(_clock, 4),
    )

    services = composition._aws_api_services(settings, cast("AwsClients", clients), core, gates)

    assert isinstance(services.serving_access, S3SignedServingAccess)
    assert isinstance(services.serving_access._access_policy, EntitledServingAccess)
    assert services.serving_access._access_policy._entitlement._gates is gates
    assert cast("Any", services.billing_storage).table_name == "tabela"


def test_runtime_aws_api_usa_o_mesmo_gate_em_runs_serving_e_runtime() -> None:
    settings = _aws_settings()
    clients = SimpleNamespace(
        dynamodb=Mock(name="dynamodb"),
        s3=Mock(name="s3"),
        step_functions=Mock(),
    )
    core = AwsProcessorCore(control_plane=Mock(), object_store=Mock())
    billing = composition._AwsBilling(
        _billing(BillingMode.DISABLED, BillingEnforcementMode.OFF),
        composition.noop_execution_started,
    )
    with (
        patch.object(composition, "_validate_runtime"),
        patch.object(composition, "StepFunctionsExecutor"),
    ):
        runtime = composition._build_aws_api_runtime(
            settings, cast("AwsClients", clients), core, billing
        )

    gates = cast("ApiBillingGates", runtime.billing_gates)
    assert cast("Any", runtime.run_authorization)._gate is gates.gate
    assert cast("Any", runtime.services).serving_access._access_policy._entitlement._gates is gates
