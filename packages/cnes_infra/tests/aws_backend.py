"""Backend moto (DynamoDB + S3) para testes de orquestração fora de cnes_infra."""

from collections.abc import Callable, Iterator
from contextlib import contextmanager
from datetime import datetime
from functools import cache
from typing import Any

from cnes_domain.control_plane.entities import RawManifestRecord
from cnes_infra.billing.settings.settings import LOCAL_BILLING_SETTINGS, BillingSettings
from cnes_infra.control_plane_store.dynamodb_adapter import DynamoDBControlPlane
from cnes_infra.object_store.s3 import S3ObjectStore

TEST_BUCKET = "cnesdata-test-objects"
_REGION = "us-east-1"


# Building a boto3 client costs ~75 ms; moto resets state per mock_aws, so one client
# per process keeps the per-test setup cheap without sharing data.
@cache
def _dynamodb_client() -> Any:
    import boto3

    return boto3.client(
        "dynamodb",
        region_name=_REGION,
        aws_access_key_id="testing",
        aws_secret_access_key="testing",  # noqa: S106
    )


@cache
def _s3_client() -> Any:
    import boto3

    return boto3.client(
        "s3",
        region_name=_REGION,
        aws_access_key_id="testing",
        aws_secret_access_key="testing",  # noqa: S106
    )


@contextmanager
def open_dynamodb_plane(
    clock: Callable[[], datetime], billing: BillingSettings = LOCAL_BILLING_SETTINGS
) -> Iterator[DynamoDBControlPlane]:
    # Lazy: chaos-infra collects tests/chaos without moto installed.
    from moto import mock_aws

    from packages.cnes_infra.tests.control_plane.test_dynamodb_adapter import (
        _TABLE_NAME,
        _create_table,
    )

    with mock_aws():
        client = _dynamodb_client()
        _create_table(client)
        yield DynamoDBControlPlane(client, _TABLE_NAME, clock, billing)


@contextmanager
def open_s3_store(bucket: str = TEST_BUCKET) -> Iterator[S3ObjectStore]:
    from moto import mock_aws

    with mock_aws():
        client = _s3_client()
        client.create_bucket(Bucket=bucket)
        yield S3ObjectStore(client, bucket)


def seed_raw_manifest(plane: DynamoDBControlPlane, record: RawManifestRecord) -> None:
    plane._transact(plane._raw_actions(record))
