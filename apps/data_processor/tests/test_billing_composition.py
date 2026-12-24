"""Matriz de billing da composição do processor: perfil x modo."""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path
from typing import Any, cast
from unittest.mock import Mock

import pytest

from cnes_domain.billing.core.execution_policy import BillingConcurrencyPolicy
from cnes_domain.billing.core.publication import BillingPublicationPolicy
from cnes_domain.runtime.profiles import BillingMode
from cnes_infra.aws.processor_settings import AwsRecoverySettings
from cnes_infra.billing.settings.settings import BillingConfigurationError, BillingSettings
from cnes_infra.control_plane_store.dynamodb_adapter import DynamoDBControlPlane
from data_processor.aws_composition import AwsExecutionPolicy, build_aws_recovery_runtime
from data_processor.orchestration.coordinator import noop_execution_started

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
        "AWS_PROCESSOR_LEASE_SECONDS": "3600",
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
        "definition": STATE_MACHINE_FIXTURE.read_text(encoding="utf-8").replace(
            '"Value": "300"',
            '"Value": "3600"',
        ),
    }
    s3 = Mock(name="s3")
    s3.get_object_lock_configuration.return_value = {
        "ObjectLockConfiguration": {"ObjectLockEnabled": "Enabled"}
    }
    clients = {"dynamodb": Mock(name="dynamodb"), "s3": s3, "stepfunctions": step_functions}
    fake = Mock(name="session")
    fake.client.side_effect = lambda service, **_: clients[service]
    return fake


def _callbacks(runtime: Any):
    return runtime.recovery._coordinator._execution.callbacks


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

    runtime = build_aws_recovery_runtime(
        AwsRecoverySettings.from_mapping(values),
        session,
        lambda: datetime(2026, 10, 12, tzinfo=UTC),
        AwsExecutionPolicy(BillingSettings.from_mapping(values), started),
    )

    callbacks = _callbacks(runtime)
    assert isinstance(runtime.recovery._control_plane, DynamoDBControlPlane)
    assert runtime.recovery._control_plane._billing.mode is BillingMode(mode)
    assert runtime.recovery._control_plane._billing.enforcement_mode.value == enforcement
    assert isinstance(callbacks.policy, BillingConcurrencyPolicy)
    assert callbacks.policy._dependencies.mode is expected
    assert callbacks.started.billing._dependencies.mode is expected
    assert callbacks.started.downstream is started


def test_aws_compoe_com_tenant_id_do_envelope_ecs_fora_do_padrao_ibge(session: Mock) -> None:
    values = _aws_values() | {"TENANT_ID": "tenant-a", "BILLING_MODE": "stripe"}

    runtime = build_aws_recovery_runtime(
        AwsRecoverySettings.from_mapping(values),
        session,
        lambda: datetime(2026, 10, 12, tzinfo=UTC),
        AwsExecutionPolicy(BillingSettings.from_mapping(values), noop_execution_started),
    )

    assert cast("Any", runtime.recovery._control_plane)._billing.mode is BillingMode.STRIPE


def test_aws_rejeita_enforcement_invalido(session: Mock) -> None:
    values = _aws_values() | {"BILLING_ENFORCEMENT_MODE": "bogus"}

    with pytest.raises(BillingConfigurationError):
        build_aws_recovery_runtime(
            AwsRecoverySettings.from_mapping(values),
            session,
            lambda: datetime(2026, 10, 12, tzinfo=UTC),
            AwsExecutionPolicy(BillingSettings.from_mapping(values), noop_execution_started),
        )


@pytest.mark.parametrize(
    ("mode", "enforcement", "expected"),
    [
        ("disabled", "off", BillingMode.DISABLED),
        ("stripe", "off", BillingMode.DISABLED),
        ("stripe", "enforce", BillingMode.STRIPE),
    ],
)
def test_aws_injeta_politica_de_publicacao_com_modo_efetivo(
    session: Mock,
    mode: str,
    enforcement: str,
    expected: BillingMode,
) -> None:
    values = _aws_values() | {"BILLING_MODE": mode, "BILLING_ENFORCEMENT_MODE": enforcement}

    runtime = build_aws_recovery_runtime(
        AwsRecoverySettings.from_mapping(values),
        session,
        lambda: datetime(2026, 10, 12, tzinfo=UTC),
        AwsExecutionPolicy(BillingSettings.from_mapping(values), noop_execution_started),
    )

    policy = runtime.recovery._coordinator._dependencies.publisher._publication_policy
    assert isinstance(policy, BillingPublicationPolicy)
    assert policy._dependencies.mode is expected
    assert policy._dependencies.control_plane is runtime.recovery._control_plane
    assert hasattr(policy._dependencies.gate, "authorize_publish_run")
