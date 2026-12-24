"""Aceitação MIG-014: a composição aws sobe sem importar o runtime legado."""

# ruff: noqa: S603
from __future__ import annotations

import json
import os
import socket
import subprocess
import sys
from pathlib import Path
from typing import NoReturn

FORBIDDEN_MODULES: tuple[str, ...] = (
    "sqlalchemy",
    "psycopg",
    "psycopg2",
    "psycopg_pool",
    "asyncpg",
    "alembic",
    "minio",
    "basedosdados",
    "google.cloud.bigquery",
    "google.cloud.bigquery_storage",
    "pandas_gbq",
    "cnes_infra.storage",
    "cnes_infra.alembic",
    "cnes_infra.ingestion.web_client",
    "cnes_infra.ingestion.db_client",
    "cnes_infra.auth.provisioned_certs",
    "cnes_infra.auth.refresh_tokens",
    "cnes_contracts.protocols",
    "data_processor.cdc_merger",
    "data_processor.processor",
    "data_processor.adapters",
    "data_processor.sources.cnes.cnes_nacional_adapter",
)
SCRUBBED_PREFIXES: tuple[str, ...] = (
    "DB_URL",
    "PG_TEST_URL",
    "MINIO_",
    "KEYCLOAK_",
    "GCP_",
    "GOOGLE_",
    "RAW_",
    "S3_",
    "AWS_",
    "OTEL_",
    "PROFILE",
)
REPO_ROOT = Path(__file__).resolve().parents[2]
STATE_MACHINE_FIXTURE = (
    REPO_ROOT / "packages/cnes_infra/tests/fixtures/step_functions/standard_inline_ecs.json"
)
STATE_MACHINE_ARN = "arn:aws:states:us-east-1:000000000000:stateMachine:cnesdata-test"
TIMEOUT_SECONDS = 120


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


def _refuse_network(*_args: object, **_kwargs: object) -> NoReturn:
    raise OSError("network=blocked")


def _fake_session() -> object:
    from unittest.mock import Mock

    step_functions = Mock(name="stepfunctions")
    step_functions.describe_state_machine.return_value = {
        "type": "STANDARD",
        "definition": STATE_MACHINE_FIXTURE.read_text(encoding="utf-8"),
    }
    s3 = Mock(name="s3")
    s3.get_object_lock_configuration.return_value = {
        "ObjectLockConfiguration": {"ObjectLockEnabled": "Enabled"},
    }
    clients = {"dynamodb": Mock(name="dynamodb"), "s3": s3, "stepfunctions": step_functions}
    session = Mock(name="session")
    session.client.side_effect = lambda service, **_: clients[service]
    return session


def _compose() -> None:
    from central_api.app import create_app
    from central_api.composition import build_runtime
    from data_processor import main as processor_main

    del processor_main
    create_app()
    build_runtime("aws", _aws_values(), _fake_session())  # type: ignore[arg-type]


def _loaded_forbidden() -> list[str]:
    return sorted(
        banned
        for banned in FORBIDDEN_MODULES
        if any(name == banned or name.startswith(f"{banned}.") for name in sys.modules)
    )


def _probe() -> None:
    socket.socket.connect = _refuse_network
    socket.create_connection = _refuse_network
    _compose()
    sys.stdout.write(json.dumps({"forbidden": _loaded_forbidden()}) + "\n")


def _child_env() -> dict[str, str]:
    env = {key: value for key, value in os.environ.items() if not key.startswith(SCRUBBED_PREFIXES)}
    return env | _aws_values()


def test_composicao_nao_importa_runtime_legado(tmp_path: Path) -> None:
    result = subprocess.run(
        [sys.executable, str(Path(__file__).resolve())],
        cwd=tmp_path,
        env=_child_env(),
        capture_output=True,
        text=True,
        timeout=TIMEOUT_SECONDS,
        check=False,
    )

    detail = f"stdout={result.stdout}\nstderr={result.stderr[-4000:]}"
    assert result.returncode == 0, detail
    report = json.loads(result.stdout.strip().splitlines()[-1])
    assert report["forbidden"] == [], detail


if __name__ == "__main__":
    _probe()
