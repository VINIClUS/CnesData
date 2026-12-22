"""Ponto de entrada do data_processor."""

from __future__ import annotations

import logging
import os
import sys
import threading
from datetime import UTC, datetime
from typing import TYPE_CHECKING

from boto3.session import Session

from cnes_domain.control_plane.environment_gate import PermitHolder
from cnes_domain.orchestration.mode_canary import is_mode_canary_namespace
from cnes_infra.aws.processor_settings import (
    AwsAuditDispatchSettings,
    AwsRecoverySettings,
    AwsUnitSettings,
)
from cnes_infra.aws.settings import AwsRuntimeConfigurationError
from cnes_infra.billing.settings import BillingConfigurationError, BillingSettings
from cnes_infra.executor.step_functions import IncompatibleStateMachine
from cnes_infra.observability import configure_json_stdout
from cnes_infra.telemetry import init_telemetry
from data_processor.aws_composition import (
    AwsAuditRuntime,
    AwsExecutionPolicy,
    build_aws_audit_runtime,
    build_aws_recovery_runtime,
    build_aws_unit_runtime,
)
from data_processor.aws_entrypoint import (
    AwsInvocation,
    AwsMode,
    EntrypointConfigurationError,
    run_aws_entrypoint,
    select_aws_invocation,
)
from data_processor.deadline import DeadlinePolicy, processor_deadline
from data_processor.mode_canary import enforce_mode_canary
from data_processor.orchestration.coordinator import noop_execution_started

if TYPE_CHECKING:
    from data_processor.aws_composition import AwsModeRuntime


def _profile_is_aws() -> bool:
    return os.environ.get("PROFILE", "").strip().lower() == "aws"


def _utc_now() -> datetime:
    return datetime.now(UTC)


def _aws_failure_exit_code(error: BaseException) -> int:
    terminal = (
        EntrypointConfigurationError,
        AwsRuntimeConfigurationError,
        IncompatibleStateMachine,
        BillingConfigurationError,
    )
    return 2 if isinstance(error, terminal) else 1


def _run_aws_profile() -> int:
    try:
        invocation = select_aws_invocation(os.environ, sys.argv[1:])
        if invocation.mode is AwsMode.DISPATCH_OUTBOX_ONCE:
            settings = AwsAuditDispatchSettings.from_mapping(os.environ)
            return _run_validated_aws(
                invocation,
                settings,
                None,
                DeadlinePolicy(invocation.mode.value, 60),
            )
        settings = (
            AwsUnitSettings.from_mapping(os.environ)
            if invocation.mode is AwsMode.RUN_UNIT
            else AwsRecoverySettings.from_mapping(os.environ)
        )
        policy = AwsExecutionPolicy(
            BillingSettings.from_mapping(os.environ),
            noop_execution_started,
            invocation.mode_canary,
            _unit_dispatch(invocation),
        )
        seconds = settings.processor_lease_seconds
        if invocation.mode is AwsMode.RUN_UNIT:
            if invocation.envelope is None:
                raise EntrypointConfigurationError("unit_envelope=required")
            seconds = invocation.envelope.lease_seconds
    except (EntrypointConfigurationError, AwsRuntimeConfigurationError, BillingConfigurationError):
        return 2
    return _run_validated_aws(
        invocation,
        settings,
        policy,
        DeadlinePolicy(invocation.mode.value, seconds),
    )


def _unit_dispatch(invocation: AwsInvocation) -> PermitHolder | None:
    envelope = invocation.envelope
    if envelope is None or not is_mode_canary_namespace(envelope.tenant_id):
        return None
    return PermitHolder(envelope.tenant_id, envelope.run_id, envelope.dispatch_id)


def _run_validated_aws(
    invocation: AwsInvocation,
    settings: AwsUnitSettings | AwsRecoverySettings | AwsAuditDispatchSettings,
    policy: AwsExecutionPolicy | None,
    deadline: DeadlinePolicy,
) -> int:
    with processor_deadline(deadline):
        try:
            configure_json_stdout("data-processor")
            init_telemetry("data-processor")
            session = Session()
            runtime = _build_aws_runtime(settings, session, policy)
            if not isinstance(runtime, AwsAuditRuntime):
                enforce_mode_canary(
                    runtime.mode_canary,
                    invocation.mode,
                    _utc_now,
                    threading.Event().wait,
                )
            return run_aws_entrypoint(invocation, runtime)
        except Exception as error:
            exit_code = _aws_failure_exit_code(error)
            logging.getLogger(__name__).exception(
                "processor_entrypoint_failed",
                extra={"exit_code": exit_code},
            )
            return exit_code


def _build_aws_runtime(
    settings: AwsUnitSettings | AwsRecoverySettings | AwsAuditDispatchSettings,
    session: Session,
    policy: AwsExecutionPolicy | None,
) -> AwsModeRuntime:
    if isinstance(settings, AwsAuditDispatchSettings):
        return build_aws_audit_runtime(settings, session, _utc_now)
    if policy is None:
        raise EntrypointConfigurationError("aws_policy=required")
    if isinstance(settings, AwsRecoverySettings):
        return build_aws_recovery_runtime(settings, session, _utc_now, policy)
    return build_aws_unit_runtime(settings, session, _utc_now, policy)


def main() -> int:
    if _profile_is_aws():
        return _run_aws_profile()
    logging.getLogger(__name__).error(
        "profile_required profile=%s",
        os.environ.get("PROFILE", "").strip().lower(),
    )
    return 1


if __name__ == "__main__":
    sys.exit(main())
