"""Matriz de billing da composição aws da central_api por modo."""

from __future__ import annotations

from pathlib import Path
from typing import Any, cast
from unittest.mock import Mock

import pytest

from central_api.composition import build_runtime, noop_execution_started
from central_api.services.run_authorization import RunAuthorizationService
from cnes_domain.billing.core.execution_policy import BillingConcurrencyPolicy
from cnes_domain.runtime.profiles import BillingMode
from cnes_infra.aws import AwsRuntimeSettings
from cnes_infra.billing.settings.settings import BillingConfigurationError
from cnes_infra.control_plane_store.dynamodb_adapter import DynamoDBControlPlane

STATE_MACHINE_ARN = "arn:aws:states:us-east-1:000000000000:stateMachine:cnesdata-test"
STATE_MACHINE_FIXTURE = (
    Path(__file__).parents[3]
    / "packages/cnes_infra/tests/fixtures/step_functions/standard_inline_ecs.json"
)


def _aws_values() -> dict[str, str]:
    return {
        "PROFILE": "aws",
        "AUTH_MODE": "oidc",
        "AWS_REGION": "us-east-1",
        "AWS_CONTROL_PLANE_TABLE": "cnesdata-test-control-plane",
        "AWS_DATA_BUCKET": "cnesdata-test-data",
        "AWS_AUDIT_BUCKET": "cnesdata-test-audit",
        "AWS_STATE_MACHINE_ARN": STATE_MACHINE_ARN,
        "AWS_PROCESSOR_CONTAINER_NAME": "processor",
        "AWS_PROCESSOR_MAX_CONCURRENCY": "8",
        "AWS_PROCESSOR_LEASE_SECONDS": "300",
        "AWS_PROCESSOR_RECOVERY_BATCH_SIZE": "100",
        "AWS_SERVING_URL_TTL_SECONDS": "300",
        "AWS_AUDIT_RETENTION_DAYS": "365",
        "OIDC_ISSUER": "https://id.example.test",
        "OIDC_AUDIENCE": "cnesdata-dashboard",
    }


@pytest.fixture
def session() -> Mock:
    step_functions = Mock(name="stepfunctions")
    step_functions.describe_state_machine.return_value = {
        "type": "STANDARD",
        "definition": STATE_MACHINE_FIXTURE.read_text(encoding="utf-8"),
    }
    s3 = Mock(name="s3")
    s3.get_object_lock_configuration.return_value = {
        "ObjectLockConfiguration": {"ObjectLockEnabled": "Enabled"}
    }
    clients = {"dynamodb": Mock(name="dynamodb"), "s3": s3, "stepfunctions": step_functions}
    fake = Mock(name="session")
    fake.client.side_effect = lambda service, **_: clients[service]
    return fake


@pytest.mark.parametrize(
    ("mode", "enforcement", "expected"),
    [
        ("disabled", "enforce", BillingMode.DISABLED),
        ("stripe", "off", BillingMode.DISABLED),
        ("stripe", "shadow", BillingMode.DISABLED),
        ("stripe", "enforce", BillingMode.STRIPE),
    ],
)
def test_aws_propaga_modo_efetivo_ao_control_plane_e_a_politica(
    session: Mock,
    mode: str,
    enforcement: str,
    expected: BillingMode,
) -> None:
    started = Mock(name="execution_started")
    values = _aws_values() | {"BILLING_MODE": mode, "BILLING_ENFORCEMENT_MODE": enforcement}

    runtime = build_runtime("aws", values, session, started)

    callbacks = runtime.run_planning._execution.callbacks
    assert isinstance(runtime.control_plane, DynamoDBControlPlane)
    assert runtime.control_plane._billing.mode is BillingMode(mode)
    assert runtime.control_plane._billing.enforcement_mode.value == enforcement
    assert isinstance(callbacks.policy, BillingConcurrencyPolicy)
    assert callbacks.policy._dependencies.mode is expected
    assert cast("Any", callbacks.started).billing._dependencies.mode is expected
    assert cast("Any", callbacks.started).downstream is started
    assert isinstance(runtime.run_authorization, RunAuthorizationService)


def test_aws_usa_noop_a_jusante_quando_nao_ha_callback_injetado(session: Mock) -> None:
    runtime = build_runtime("aws", _aws_values(), session)

    started = runtime.run_planning._execution.callbacks.started
    assert cast("Any", started).downstream is noop_execution_started


def test_aws_rejeita_enforcement_invalido(session: Mock) -> None:
    values = _aws_values() | {"BILLING_ENFORCEMENT_MODE": "bogus"}

    with pytest.raises(BillingConfigurationError):
        build_runtime("aws", values, session)


def test_settings_aws_continuam_ignorando_billing_mode() -> None:
    settings = AwsRuntimeSettings.from_mapping(_aws_values() | {"BILLING_MODE": "stripe"})

    assert settings.control_plane_table == "cnesdata-test-control-plane"
