"""Plugin pytest da matriz: provisiona os recursos fixos de test_aws_adapter_matrix num stack novo.

Uso: pytest -p tests.acceptance._phase2_resources tests/integration/test_aws_adapter_matrix.py
"""

from __future__ import annotations

import os
from typing import Any, cast

import boto3
import pytest
from botocore.config import Config

from tests.integration.aws.conftest import _create_table

TABLE_NAME = "cnesdata-control-plane"
DATA_BUCKET = "cnesdata-test"
AUDIT_BUCKET = "cnesdata-audit-test"
_REGION = "us-east-1"


def _client(service: str, endpoint_variable: str) -> Any:
    return boto3.client(
        cast("Any", service),
        endpoint_url=os.environ[endpoint_variable],
        region_name=_REGION,
        config=Config(retries={"max_attempts": 2}, s3={"addressing_style": "path"}),
    )


def provision() -> None:
    """Raises: pytest.UsageError: recursos já existem (o teste só vale num stack recém-criado)."""
    dynamodb = _client("dynamodb", "DYNAMODB_ENDPOINT")
    s3 = _client("s3", "S3_ENDPOINT")
    buckets = {bucket["Name"] for bucket in s3.list_buckets().get("Buckets", ())}
    if TABLE_NAME in dynamodb.list_tables()["TableNames"] or AUDIT_BUCKET in buckets:
        raise pytest.UsageError("phase2_resources=exist action=recreate_emulators")
    _create_table(dynamodb, TABLE_NAME)
    s3.create_bucket(Bucket=DATA_BUCKET)
    s3.create_bucket(Bucket=AUDIT_BUCKET, ObjectLockEnabledForBucket=True)


def pytest_sessionstart(session: pytest.Session) -> None:
    provision()
