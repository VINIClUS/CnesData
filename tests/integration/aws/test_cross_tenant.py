"""Negação cross-tenant do serving AWS composto: membership antes de qualquer assinatura."""

from __future__ import annotations

from typing import TYPE_CHECKING, cast

import httpx
import pytest

from central_api.services.serving_access import ServingUnavailable
from central_api.serving.aws_signed import ServingKeyForbidden
from cnes_domain.kernel.types import TenantId
from tests.integration.aws._harness import publish_version, seed_membership, serving_request

if TYPE_CHECKING:
    from fastapi.testclient import TestClient

    from central_api.composition import AwsApiServices
    from tests.integration.aws._harness import AwsTestRuntime

pytestmark = [pytest.mark.dynamodb_local, pytest.mark.s3_integration]

_OVERVIEW = "/api/v1/dashboard/serving/cnes/overview"
_ENVELOPE_KEYS = {"url", "version_id", "expires_in"}
_FORBIDDEN_NAMES = (
    "../../raw/data.parquet",
    "../../normalized/data.parquet",
    "../../reconciliation/data.parquet",
    "../../tmp/data.json",
    "../../audit/event.json",
)


def _get_overview(client: TestClient, user_id: str, tenant_id: TenantId) -> httpx.Response:
    return client.get(
        _OVERVIEW,
        headers={"Authorization": f"Bearer {user_id}", "X-Tenant-Id": tenant_id},
        follow_redirects=False,
    )


def test_tenant_b_nao_le_pointer_ou_serving_do_tenant_a(
    aws_runtime: AwsTestRuntime,
    serving_client: TestClient,
) -> None:
    seed_membership(aws_runtime, TenantId("tenant-a"), "user-a")
    seed_membership(aws_runtime, TenantId("tenant-b"), "user-b")
    publish_version(aws_runtime, "run-a", tenant_id=TenantId("tenant-a"))

    denied = _get_overview(serving_client, "user-b", TenantId("tenant-a"))

    assert (denied.status_code, denied.json()) == (403, {"detail": "tenant_not_allowed"})
    assert aws_runtime.s3.presigned == []
    granted = _get_overview(serving_client, "user-a", TenantId("tenant-a"))
    envelope = granted.json()
    assert (granted.status_code, set(envelope)) == (200, _ENVELOPE_KEYS)
    assert (envelope["version_id"], envelope["expires_in"]) == ("run-a", 300)
    assert granted.headers["cache-control"] == "private, no-store"
    assert "location" not in granted.headers
    assert [call["Params"]["Key"] for call in aws_runtime.s3.presigned] == [
        "serving/tenant-a/run-a/overview.json",
    ]


def test_url_do_envelope_entrega_o_documento_sem_cache(
    aws_runtime: AwsTestRuntime,
    serving_client: TestClient,
) -> None:
    seed_membership(aws_runtime, TenantId("tenant-a"), "user-a")
    publish_version(aws_runtime, "run-a", tenant_id=TenantId("tenant-a"))
    envelope = _get_overview(serving_client, "user-a", TenantId("tenant-a")).json()

    with httpx.Client(trust_env=False, follow_redirects=False) as s3:
        document = s3.get(envelope["url"])

    assert document.status_code == 200
    assert document.json() == {"schema_version": "cnes-serving-v1"}
    assert document.headers["cache-control"] == "private, no-store"


def test_request_nao_assina_raw_normalized_reconciliation_ou_audit(
    aws_runtime: AwsTestRuntime,
) -> None:
    seed_membership(aws_runtime, TenantId("tenant-a"), "user-a")
    publish_version(aws_runtime, "run-a", tenant_id=TenantId("tenant-a"))
    access = cast("AwsApiServices", aws_runtime.api.services).serving_access

    for relative_name in _FORBIDDEN_NAMES:
        request = serving_request("user-a", TenantId("tenant-a"), relative_name)
        with pytest.raises(ServingKeyForbidden, match="serving_key_forbidden"):
            access.grant(request, aws_runtime.clock.now())

    assert aws_runtime.s3.presigned == []


def test_servico_nega_grant_a_membro_de_outro_tenant_sem_assinar(
    aws_runtime: AwsTestRuntime,
) -> None:
    seed_membership(aws_runtime, TenantId("tenant-a"), "user-a")
    seed_membership(aws_runtime, TenantId("tenant-b"), "user-b")
    publish_version(aws_runtime, "run-a", tenant_id=TenantId("tenant-a"))
    access = cast("AwsApiServices", aws_runtime.api.services).serving_access
    now = aws_runtime.clock.now()

    with pytest.raises(ServingUnavailable) as denied:
        access.grant(serving_request("user-b", TenantId("tenant-a"), "overview.json"), now)

    assert denied.value.code == "membership_denied"
    assert aws_runtime.s3.presigned == []
    granted = access.grant(serving_request("user-a", TenantId("tenant-a"), "overview.json"), now)
    assert granted.version_id == "run-a"
    assert [call["Params"]["Key"] for call in aws_runtime.s3.presigned] == [
        "serving/tenant-a/run-a/overview.json",
    ]
