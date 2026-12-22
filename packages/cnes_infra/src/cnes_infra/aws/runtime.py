"""Bundle de clientes boto3 e adapters estáveis do profile aws."""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING, cast

from botocore.config import Config

from cnes_domain.orchestration.dispatch_admission import AdmissionDependencies, EnvironmentAdmission
from cnes_domain.ports.environment_gate import UNGATED_ADMISSION, EnvironmentGatePort
from cnes_infra.audit.s3_object_lock_sink import S3ObjectLockAuditSink
from cnes_infra.aws.settings import AwsRuntimeConfigurationError
from cnes_infra.billing.settings import LOCAL_BILLING_SETTINGS, BillingSettings
from cnes_infra.control_plane.dynamodb_adapter import DynamoDBControlPlane
from cnes_infra.executor.step_functions import StepFunctionsExecutionProbe
from cnes_infra.object_store.s3 import S3ObjectStore

if TYPE_CHECKING:
    from collections.abc import Callable
    from datetime import datetime

    from boto3.session import Session
    from botocore.client import BaseClient

    from cnes_domain.orchestration.mode_canary import ModeCanaryAdmissionProvider
    from cnes_domain.ports.audit import AuditSinkPort
    from cnes_domain.ports.control_plane import ControlPlanePort
    from cnes_domain.ports.environment_gate import DispatchAdmissionPort
    from cnes_domain.ports.object_store import ObjectStorePort
    from cnes_infra.aws.processor_settings import AwsUnitSettings
    from cnes_infra.aws.settings import AwsRuntimeSettings


@dataclass(frozen=True, slots=True)
class AwsClients:
    dynamodb: BaseClient
    s3: BaseClient
    step_functions: BaseClient


@dataclass(frozen=True, slots=True)
class AwsRuntimeComponents:
    control_plane: ControlPlanePort
    object_store: ObjectStorePort
    audit_sink: AuditSinkPort


def create_aws_clients(
    settings: AwsRuntimeSettings | AwsUnitSettings,
    session: Session,
) -> AwsClients:
    """Args: settings: Configuração do profile aws. session: Sessão boto3 da provider chain.
    Returns: Clientes DynamoDB, S3 (SigV4) e Step Functions.
    """
    return AwsClients(
        dynamodb=cast(
            "BaseClient",
            session.client(  # pyright: ignore[reportUnknownMemberType]
                "dynamodb",
                region_name=settings.region,
                endpoint_url=settings.dynamodb_endpoint_url,
            ),
        ),
        # With endpoint_url set, boto3 may fall back to SigV2 presigning. Without it, "auto"
        # addressing presigns on the global host, which answers 307 outside us-east-1.
        s3=cast(
            "BaseClient",
            session.client(  # pyright: ignore[reportUnknownMemberType]
                "s3",
                region_name=settings.region,
                endpoint_url=settings.service_endpoint_url,
                config=Config(
                    signature_version="s3v4",
                    s3=(
                        {"addressing_style": "virtual"}
                        if settings.service_endpoint_url is None
                        else None
                    ),
                ),
            ),
        ),
        step_functions=cast(
            "BaseClient",
            session.client(  # pyright: ignore[reportUnknownMemberType]
                "stepfunctions",
                region_name=settings.region,
                endpoint_url=settings.service_endpoint_url,
            ),
        ),
    )


@dataclass(frozen=True, slots=True)
class AwsProcessorCore:
    control_plane: ControlPlanePort
    object_store: ObjectStorePort


def build_aws_processor_core(
    settings: AwsRuntimeSettings | AwsUnitSettings,
    clients: AwsClients,
    clock: Callable[[], datetime],
    billing: BillingSettings,
) -> AwsProcessorCore:
    """Args: settings: Configuração. clients: Clientes. clock: Relógio. billing: Política.
    Returns: Control plane e object store sem sink de auditoria.
    """
    return AwsProcessorCore(
        control_plane=DynamoDBControlPlane(
            client=clients.dynamodb,
            table_name=settings.control_plane_table,
            clock=clock,
            billing=billing,
        ),
        object_store=S3ObjectStore(client=clients.s3, bucket=settings.data_bucket, prefix=""),
    )


def build_aws_runtime(
    settings: AwsRuntimeSettings,
    clients: AwsClients,
    clock: Callable[[], datetime],
    billing: BillingSettings = LOCAL_BILLING_SETTINGS,
) -> AwsRuntimeComponents:
    """Args: settings: Configuração. clients: Clientes boto3. clock: Relógio injetado.
        billing: Settings de billing aplicados ao claim de unidades.
    Returns: Adapters sobre os recursos configurados, sem provisionamento.
    Raises: ValueError: Quando o bucket de auditoria não tem Object Lock.
    """
    core = build_aws_processor_core(settings, clients, clock, billing)
    return AwsRuntimeComponents(
        control_plane=core.control_plane,
        object_store=core.object_store,
        audit_sink=S3ObjectLockAuditSink(
            client=clients.s3,
            bucket=settings.audit_bucket,
            retention_days=settings.audit_retention_days,
        ),
    )


def build_dispatch_admission(
    settings: AwsRuntimeSettings | AwsUnitSettings,
    clients: AwsClients,
    control_plane: ControlPlanePort,
    mode_canary: ModeCanaryAdmissionProvider | None = None,
) -> DispatchAdmissionPort:
    """Args: settings: Configuração. clients: Clientes boto3. control_plane: Do runtime.
        mode_canary: Provider do contexto sintético; exige a política de produção.
    Returns: Gate do ambiente com o probe do executor sob a política de produção; sem gate
        fora dela.
    Raises: AwsRuntimeConfigurationError: Produção com control plane sem gate de ambiente ou
        contexto sintético fora da produção.
    """
    if not settings.production_policy:
        if mode_canary is not None:
            raise AwsRuntimeConfigurationError("mode_canary_requires_production")
        return UNGATED_ADMISSION
    if not isinstance(control_plane, EnvironmentGatePort):
        raise AwsRuntimeConfigurationError("environment_gate_unsupported")
    probe = StepFunctionsExecutionProbe(clients.step_functions, settings.state_machine_arn)
    dependencies = AdmissionDependencies(control_plane, probe, control_plane, mode_canary)
    return EnvironmentAdmission(
        dependencies,
        settings.environment,
        settings.processor_lease_seconds,
    )


__all__ = [
    "AwsClients",
    "AwsProcessorCore",
    "AwsRuntimeComponents",
    "build_aws_processor_core",
    "build_aws_runtime",
    "build_dispatch_admission",
    "create_aws_clients",
]
