"""Settings e bundle de adapters do profile aws."""

from cnes_infra.aws.credentials import (
    CredentialAdoption,
    register_signing_observer,
    require_process_credentials,
    watch_credentials,
)
from cnes_infra.aws.mode_canary import ModeCanaryContext, canonical_text, start_effect_id
from cnes_infra.aws.processor_settings import (
    AwsAuditDispatchSettings,
    AwsRecoverySettings,
    AwsUnitSettings,
)
from cnes_infra.aws.runtime import (
    AwsClients,
    AwsProcessorCore,
    build_aws_processor_core,
    build_dispatch_admission,
    create_aws_clients,
)
from cnes_infra.aws.settings import (
    AwsRuntimeConfigurationError,
    AwsRuntimeSettings,
    production_policy_enabled,
)

__all__ = (
    "AwsAuditDispatchSettings",
    "AwsClients",
    "AwsProcessorCore",
    "AwsRecoverySettings",
    "AwsRuntimeConfigurationError",
    "AwsRuntimeSettings",
    "AwsUnitSettings",
    "CredentialAdoption",
    "ModeCanaryContext",
    "build_aws_processor_core",
    "build_dispatch_admission",
    "canonical_text",
    "create_aws_clients",
    "production_policy_enabled",
    "register_signing_observer",
    "require_process_credentials",
    "start_effect_id",
    "watch_credentials",
)
