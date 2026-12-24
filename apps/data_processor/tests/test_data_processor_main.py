"""Testes do ponto de entrada main do data_processor."""

import logging
from contextlib import nullcontext
from datetime import UTC, datetime
from unittest.mock import Mock, patch

import pytest

from cnes_domain.kernel.types import TenantId

_NOW = datetime(2026, 9, 27, 12, tzinfo=UTC)


@pytest.fixture(autouse=True)
def _guard_deadline(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv(
        "DB_URL",
        "postgresql+psycopg://offline:offline@127.0.0.1:1/offline",
    )
    monkeypatch.setattr(
        "data_processor.main.processor_deadline",
        nullcontext,
    )


def _control_plane_com_run_falho():
    from cnes_domain.control_plane.entities import Run, RunDependency
    from cnes_domain.control_plane.enums import RunState
    from cnes_domain.ports.control_plane import ControlPlanePort

    def run(run_id: str, state: RunState) -> Run:
        return Run(
            tenant_id=TenantId("354130"),
            run_id=run_id,
            competencia="2026-08",
            dataset_name="cnes",
            state=state,
            dependencies=(
                RunDependency(source_type="CNES_LOCAL", file_subtype="CNES_VINCULO", required=True),
            ),
            missing_sources=(),
            created_at=_NOW,
        )

    def get_run(tenant_id: TenantId, run_id: str) -> Run:
        if run_id == "r1":
            raise ConnectionError("control_plane=unavailable")
        return run(run_id, RunState.PUBLISHED)

    control_plane = Mock(spec=ControlPlanePort)
    control_plane.list_recoverable_runs.return_value = (
        run("r1", RunState.PROCESSING),
        run("r2", RunState.PROCESSING),
    )
    control_plane.get_run.side_effect = get_run
    return control_plane


def _runtime_com_run_falho():
    from cnes_domain.execution.ports import (
        ExecutionCallbacks,
        ExecutionPolicyConfig,
        ProcessorExecutorPort,
    )
    from data_processor.aws_composition import AwsRecoveryRuntime
    from data_processor.orchestration.coordinator import (
        CoordinatorDependencies,
        PipelineCoordinator,
        allow_execution,
        noop_execution_started,
    )
    from data_processor.orchestration.publisher import DatasetPublisher
    from data_processor.recovery import ProcessorRecovery

    control_plane = _control_plane_com_run_falho()
    coordinator = PipelineCoordinator(
        CoordinatorDependencies(
            control_plane=control_plane,
            executor=Mock(spec=ProcessorExecutorPort),
            publisher=Mock(spec=DatasetPublisher),
            clock=lambda: _NOW,
        ),
        ExecutionPolicyConfig(2, 3600, ExecutionCallbacks(allow_execution, noop_execution_started)),
    )
    runtime = AwsRecoveryRuntime(
        recovery=ProcessorRecovery(control_plane, coordinator, clock=lambda: _NOW),
    )
    return runtime, control_plane


class TestMainProfileAws:
    @pytest.fixture(autouse=True)
    def _aws_profile(self, monkeypatch):
        import sys

        values = {
            "PROFILE": "aws",
            "BILLING_MODE": "disabled",
            "BILLING_ENFORCEMENT_MODE": "off",
            "AWS_REGION": "us-east-2",
            "AWS_CONTROL_PLANE_TABLE": "cnesdata-control-plane",
            "AWS_DATA_BUCKET": "cnesdata-data",
            "AWS_STATE_MACHINE_ARN": (
                "arn:aws:states:us-east-2:000000000000:stateMachine:cnesdata-processor"
            ),
            "AWS_PROCESSOR_CONTAINER_NAME": "processor",
            "AWS_PROCESSOR_MAX_CONCURRENCY": "1",
            "AWS_PROCESSOR_LEASE_SECONDS": "3600",
            "AWS_PROCESSOR_RECOVERY_BATCH_SIZE": "100",
            "AWS_PRODUCTION_POLICY": "true",
            "AWS_ENVIRONMENT": "prod",
            "AWS_PUBLIC_SUBNET_IDS": "subnet-00000000000000001,subnet-00000000000000002",
            "AWS_SECURITY_GROUP_ID": "sg-00000000000000001",
        }
        for name, value in values.items():
            monkeypatch.setenv(name, value)
        for name in (
            "TENANT_ID",
            "RUN_ID",
            "WAVE_ID",
            "DISPATCH_ID",
            "UNIT_ID",
            "EXECUTION_OWNER",
            "LEASE_SECONDS",
        ):
            monkeypatch.delenv(name, raising=False)
        monkeypatch.setattr(sys, "argv", ["data_processor", "recover-once"])

    def test_main_aws_entrega_runtime_ao_entrypoint(self):
        import os

        from cnes_infra.aws.processor_settings import AwsRecoverySettings
        from cnes_infra.billing.settings.settings import BillingSettings
        from data_processor.aws_composition import AwsExecutionPolicy, AwsRecoveryRuntime
        from data_processor.aws_entrypoint import select_aws_invocation
        from data_processor.main import _utc_now
        from data_processor.orchestration.coordinator import noop_execution_started

        expected = AwsRecoveryRuntime(Mock())
        with (
            patch("data_processor.main.configure_json_stdout"),
            patch("data_processor.main.init_telemetry"),
            patch("data_processor.main.Session") as session_cls,
            patch(
                "data_processor.main.build_aws_recovery_runtime",
                return_value=expected,
            ) as build,
            patch("data_processor.main.run_aws_entrypoint", return_value=0) as entrypoint,
        ):
            from data_processor.main import main

            rc = main()

        assert rc == 0
        build.assert_called_once_with(
            AwsRecoverySettings.from_mapping(os.environ),
            session_cls.return_value,
            _utc_now,
            AwsExecutionPolicy(
                BillingSettings.from_mapping(os.environ),
                noop_execution_started,
            ),
        )
        entrypoint.assert_called_once_with(
            select_aws_invocation(os.environ, ["recover-once"]),
            expected,
        )

    def test_main_aws_nao_instala_file_handler(self):
        from logging.handlers import RotatingFileHandler

        root = logging.getLogger()
        handlers_before = root.handlers[:]
        with (
            patch("data_processor.main.configure_json_stdout") as configure,
            patch("data_processor.main.init_telemetry"),
            patch("data_processor.main.Session"),
            patch("data_processor.main.build_aws_recovery_runtime"),
            patch("data_processor.main.run_aws_entrypoint", return_value=0),
        ):
            from data_processor.main import main

            main()

        configure.assert_called_once_with("data-processor")
        assert root.handlers == handlers_before
        assert not any(isinstance(h, RotatingFileHandler) for h in root.handlers)

    @pytest.mark.parametrize("failing", ["build_aws_recovery_runtime", "run_aws_entrypoint"])
    def test_main_aws_falha_retorna_nao_zero_com_evento_json(self, failing, caplog):
        caplog.set_level(logging.ERROR, logger="data_processor.main")
        with (
            patch("data_processor.main.configure_json_stdout"),
            patch("data_processor.main.init_telemetry"),
            patch("data_processor.main.Session"),
            patch("data_processor.main.build_aws_recovery_runtime"),
            patch("data_processor.main.run_aws_entrypoint", return_value=0),
            patch(f"data_processor.main.{failing}", side_effect=RuntimeError("aws=down")),
        ):
            from data_processor.main import main

            rc = main()

        assert rc == 1
        assert [record.getMessage() for record in caplog.records] == [
            "processor_entrypoint_failed",
        ]

    def test_main_aws_recover_once_sai_1_quando_um_run_da_passada_falha(
        self,
        monkeypatch,
        caplog,
    ):
        from data_processor.aws_entrypoint import _ENVELOPE_NAMES
        from data_processor.main import main

        for name in _ENVELOPE_NAMES:
            monkeypatch.delenv(name, raising=False)
        runtime, control_plane = _runtime_com_run_falho()
        caplog.set_level(logging.INFO)
        with (
            patch("data_processor.main.configure_json_stdout"),
            patch("data_processor.main.init_telemetry"),
            patch("data_processor.main.Session"),
            patch("data_processor.main.build_aws_recovery_runtime", return_value=runtime),
        ):
            rc = main()

        assert rc == 1
        assert [call.args for call in control_plane.get_run.call_args_list] == [
            ("354130", "r1"),
            ("354130", "r2"),
        ]
        events = [
            record.getMessage()
            for record in caplog.records
            if record.name in {"data_processor.recovery", "data_processor.main"}
        ]
        assert events == [
            "processor_recovery_scanned",
            "processor_execution_observed",
            "processor_recovery_completed",
            "processor_entrypoint_failed",
        ]
