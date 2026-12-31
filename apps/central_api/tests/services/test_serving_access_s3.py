"""Leituras S3 do acesso serving, medidas em moto."""

from __future__ import annotations

from datetime import UTC, datetime
from hashlib import sha256
from io import BytesIO
from typing import TYPE_CHECKING, Any, cast

import boto3
import pytest
from botocore.exceptions import ClientError
from botocore.stub import Stubber
from moto import mock_aws

from central_api.services.serving_access import LocalServingAccess, ServingUnavailable
from central_api.serving.aws_signed import (
    S3SignedServingAccess,
    SignedServingRequest,
    SignedServingSettings,
)
from cnes_contracts.manifests.outputs import OutputManifest, RunManifest
from cnes_domain.control_plane.entities import DatasetPointer, DatasetVersion, Membership
from cnes_domain.kernel.types import TenantId
from cnes_domain.ports.serving import ServingRequest
from cnes_infra.object_store import S3ObjectStore

if TYPE_CHECKING:
    from cnes_domain.ports import ControlPlanePort

NOW = datetime(2026, 7, 2, tzinfo=UTC)
TENANT = TenantId("354130")
RUN_ID = "run-1"
BUCKET = "data-bucket"
MANIFEST_KEY = f"reconciliation/{TENANT}/2026-07/{RUN_ID}/run-manifest.json"
SERVING_KEY = f"serving/{TENANT}/{RUN_ID}/overview.json"
BODY = b'{"ok": true}'
ACCESS = ServingRequest(user_id="user-1", tenant_id=TENANT, dataset_name="cnes")


class ControlPlane:
    def get_membership(self, tenant_id: TenantId, user_id: str) -> Membership:
        return Membership(tenant_id=tenant_id, user_id=user_id, role="viewer", created_at=NOW)

    def get_dataset_pointer(self, tenant_id: TenantId, dataset_name: str) -> DatasetPointer:
        return DatasetPointer(
            tenant_id=tenant_id,
            dataset_name=dataset_name,
            pointer_name="current",
            version_id=RUN_ID,
            updated_at=NOW,
        )

    def get_dataset_version(
        self, tenant_id: TenantId, dataset_name: str, version_id: str
    ) -> DatasetVersion:
        return DatasetVersion(
            tenant_id=tenant_id,
            dataset_name=dataset_name,
            version_id=version_id,
            run_id=version_id,
            run_manifest_key=MANIFEST_KEY,
            created_at=NOW,
        )


def manifest_body() -> bytes:
    serving = OutputManifest(
        manifest_version=1,
        manifest_id="serving-overview",
        tenant_id=TENANT,
        layer="serving",
        source_type=None,
        competencia="2026-07",
        run_id=RUN_ID,
        unit_id="unit-1",
        attempt=1,
        schema_version="serving-v1",
        object_key=SERVING_KEY,
        object_sha256=sha256(BODY).hexdigest(),
        row_count=1,
        created_at=NOW,
    )
    manifest = RunManifest(
        manifest_version=1,
        tenant_id=TENANT,
        dataset_name="cnes",
        run_id=RUN_ID,
        competencia="2026-07",
        outputs=(serving,),
        missing_sources=(),
        published_at=NOW,
    )
    return manifest.model_dump_json().encode()


def s3_session() -> Any:
    return boto3.client("s3", region_name="us-east-1")


@pytest.fixture
def s3_client():
    with mock_aws():
        client = s3_session()
        client.create_bucket(Bucket=BUCKET)
        yield client


def local_access(client: Any) -> LocalServingAccess:
    return LocalServingAccess(
        cast("ControlPlanePort", ControlPlane()), S3ObjectStore(client, BUCKET)
    )


def test_requisicao_de_serving_le_o_manifesto_exatamente_uma_vez(s3_client: Any) -> None:
    s3_client.put_object(Bucket=BUCKET, Key=SERVING_KEY, Body=BODY)
    s3_client.put_object(Bucket=BUCKET, Key=MANIFEST_KEY, Body=manifest_body())
    reads: list[str] = []
    s3_client.meta.events.register(
        "provide-client-params.s3.GetObject",
        lambda params, **_: reads.append(params["Key"]),
    )
    signed = S3SignedServingAccess(
        local_access(s3_client),
        S3ObjectStore(s3_client, BUCKET),
        s3_session(),
        SignedServingSettings(bucket=BUCKET, ttl_seconds=300),
    )

    signed.grant(SignedServingRequest(access=ACCESS, relative_name="overview.json"), NOW)

    assert reads == [MANIFEST_KEY, SERVING_KEY, SERVING_KEY]


@pytest.mark.parametrize(
    ("body", "code"),
    [(None, "run_manifest_missing"), (b"not-json", "run_manifest_invalid")],
)
def test_manifesto_recusado_no_s3_mantem_o_codigo(
    s3_client: Any, body: bytes | None, code: str
) -> None:
    if body is not None:
        s3_client.put_object(Bucket=BUCKET, Key=MANIFEST_KEY, Body=body)

    with pytest.raises(ServingUnavailable) as captured:
        local_access(s3_client).authorize(ACCESS)

    assert captured.value.code == code


def test_acesso_negado_ao_manifesto_propaga_o_erro_do_s3(s3_client: Any) -> None:
    with Stubber(s3_client) as stubber:
        stubber.add_client_error("get_object", "AccessDenied", http_status_code=403)
        stubber.add_client_error("get_object", "AccessDenied", http_status_code=403)

        with pytest.raises(ClientError, match="AccessDenied"):
            local_access(s3_client).authorize(ACCESS)


def test_falha_transitoria_na_leitura_propaga_o_erro_original(s3_client: Any) -> None:
    s3_client.put_object(Bucket=BUCKET, Key=MANIFEST_KEY, Body=manifest_body())
    with Stubber(s3_client) as stubber:
        stubber.add_client_error("get_object", "SlowDown", http_status_code=503)
        stubber.add_response(
            "get_object",
            {"Body": BytesIO(manifest_body())},
            {"Bucket": BUCKET, "Key": MANIFEST_KEY},
        )

        with pytest.raises(ClientError, match="SlowDown"):
            local_access(s3_client).authorize(ACCESS)
