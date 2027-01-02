"""Provisionamento de agente no perfil aws contra o DynamoDB Local, até o manifesto raw."""

from __future__ import annotations

import os
from contextlib import suppress
from datetime import UTC, datetime
from hashlib import sha256
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any
from unittest.mock import Mock, patch
from uuid import uuid4

import boto3
import pytest
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError
from fastapi.testclient import TestClient

from central_api.app import create_app
from central_api.auth import MembershipAuthorizer
from central_api.composition import AwsApiServices, RuntimeComponents
from central_api.services.delta_policy import DeltaPolicy
from central_api.services.raw_ingestion import RawIngestionService
from cnes_contracts import RawManifest, SnapshotMode, SourceType
from cnes_domain.control_plane.entities import Job, Membership, OutboxEvent, Tenant
from cnes_domain.control_plane.enums import JobState
from cnes_domain.kernel.types import TenantId
from cnes_infra.auth import OidcPrincipal
from cnes_infra.auth.dynamodb_memberships import DynamoDBMembershipCandidates
from cnes_infra.control_plane_store.dynamodb_adapter import DynamoDBControlPlane
from packages.cnes_infra.tests.billing.revocation_support import create_named_table
from scripts.memory_object_store import InMemoryObjectStore

from .agent_flow import (
    PROXY_PEER,
    TENANT,
    UNTRUSTED_PEER,
    access_token,
    cert_header,
    provision,
    rotate,
    whoami,
)

if TYPE_CHECKING:
    from collections.abc import Iterator
    from pathlib import Path

pytestmark = pytest.mark.dynamodb_local

ENDPOINT = os.getenv("DYNAMODB_ENDPOINT_URL", "http://127.0.0.1:18000")
ISSUER = "https://id.example.test"
SUBJECT = "user-oidc-1"
BODY = b"parquet-bytes"


def _local_client() -> Any:
    client = boto3.client(
        "dynamodb",
        endpoint_url=ENDPOINT,
        region_name="us-east-1",
        aws_access_key_id="test",
        aws_secret_access_key="test",  # noqa: S106
        config=Config(retries={"max_attempts": 1}, connect_timeout=2, read_timeout=10),
    )
    try:
        client.list_tables(Limit=1)
    except (BotoCoreError, ClientError, OSError):
        pytest.skip("reason=dynamodb_local_unreachable")
    return client


def _aws_env(table: str, ca: tuple[Path, Path]) -> dict[str, str]:
    return {
        "PROFILE": "aws",
        "AUTH_MODE": "oidc",
        "AWS_REGION": "us-east-1",
        "AWS_ACCESS_KEY_ID": "test",
        "AWS_SECRET_ACCESS_KEY": "test",
        "AWS_CONTROL_PLANE_TABLE": table,
        "AWS_DATA_BUCKET": "data",
        "AWS_AUDIT_BUCKET": "audit",
        "AWS_STATE_MACHINE_ARN": "arn:aws:states:us-east-1:000000000000:stateMachine:sm",
        "AWS_PROCESSOR_CONTAINER_NAME": "processor",
        "AWS_PROCESSOR_MAX_CONCURRENCY": "8",
        "AWS_PROCESSOR_LEASE_SECONDS": "300",
        "AWS_PROCESSOR_RECOVERY_BATCH_SIZE": "100",
        "AWS_SERVING_URL_TTL_SECONDS": "300",
        "AWS_AUDIT_RETENTION_DAYS": "365",
        "OIDC_ISSUER": ISSUER,
        "OIDC_AUDIENCE": "cnesdata-dashboard",
        "DYNAMODB_ENDPOINT_URL": ENDPOINT,
        "TRUSTED_PROXY_CIDRS": "172.16.0.0/12",
        "AUTH_CA_CERT_PATH": str(ca[0]),
        "AUTH_CA_KEY_PATH": str(ca[1]),
        "AUTH_DEVICE_VERIFICATION_URI": "https://example/activate",
    }


def _components(control_plane: DynamoDBControlPlane, store: Any, client: Any, table: str):
    membership = MembershipAuthorizer(
        control_plane,
        DynamoDBMembershipCandidates(client, table),
    )
    return RuntimeComponents(
        control_plane=control_plane,
        object_store=store,
        executor=Mock(),
        raw_ingestion=RawIngestionService(control_plane, store, DeltaPolicy()),
        source_catalog=Mock(),
        run_planning=Mock(),
        services=AwsApiServices(
            membership_authorizer=membership, serving_access=Mock(), access_requests=Mock()
        ),
    )


def _seed_tenant(control_plane: DynamoDBControlPlane, tenant_id: TenantId = TENANT) -> None:
    now = datetime.now(UTC)
    control_plane.put_tenant(
        Tenant(tenant_id=tenant_id, municipality_name="Epitácio", created_at=now),
    )
    control_plane.put_membership(
        Membership(
            tenant_id=tenant_id,
            user_id=SUBJECT,
            role="gestor",
            created_at=now,
            oidc_issuer=ISSUER,
        )
    )


class _Verifier:
    def __init__(self, *_: object) -> None:
        pass

    def verify(self, token: str) -> OidcPrincipal:
        assert token == "valid-token"  # noqa: S105
        return OidcPrincipal(issuer=ISSUER, subject=SUBJECT, email=None, display_name=None)


@pytest.fixture
def stack(session_root_ca, monkeypatch) -> Iterator[SimpleNamespace]:
    client = _local_client()
    table = f"agent-auth-{uuid4().hex[:12]}"
    create_named_table(client, table)
    for name, value in _aws_env(table, session_root_ca).items():
        monkeypatch.setenv(name, value)
    control_plane = DynamoDBControlPlane(client, table, lambda: datetime.now(UTC))
    _seed_tenant(control_plane)
    runtime = _components(control_plane, InMemoryObjectStore(), client, table)
    try:
        with (
            patch("central_api.deps.build_runtime", return_value=runtime),
            patch("central_api.deps.OidcVerifier", _Verifier),
            TestClient(create_app(), client=PROXY_PEER) as test_client,
        ):
            yield SimpleNamespace(
                client=test_client,
                control_plane=control_plane,
                dynamodb=client,
                table=table,
            )
    finally:
        with suppress(client.exceptions.ResourceNotFoundException):
            client.delete_table(TableName=table)


def _activate(client: TestClient, tenant_id: TenantId = TENANT):
    return lambda user_code: client.post(
        "/api/v1/activate/confirm",
        headers={"Authorization": "Bearer valid-token"},
        json={"user_code": user_code, "tenant_id": tenant_id},
    )


def _seed_job(control_plane: DynamoDBControlPlane, agent_id: str) -> None:
    now = datetime.now(UTC)
    job = Job(
        tenant_id=TENANT,
        job_id="job-aws-1",
        agent_id=agent_id,
        source_type=SourceType.CNES_LOCAL.value,
        file_subtype="CNES_VINCULO",
        competencia="2026-01",
        requested_snapshot_mode=SnapshotMode.FULL.value,
        state=JobState.PENDING,
        attempt=0,
        fencing_token=0,
        lease_owner=None,
        lease_until=None,
        result_manifest_id=None,
        result_manifest_key=None,
        error_code=None,
        created_at=now,
    )
    event = OutboxEvent(
        tenant_id=TENANT,
        event_id=sha256(b"job.created\x1fjob-aws-1").hexdigest(),
        event_type="job.created",
        aggregate_id="job-aws-1",
        payload={"job_id": "job-aws-1"},
        created_at=now,
        delivered_at=None,
    )
    control_plane.create_job(job, event)


def _manifest(job: dict[str, Any], agent_id: str) -> RawManifest:
    key = f"raw/{TENANT}/CNES_LOCAL/2026-01/snap-1/data.parquet"
    return RawManifest(
        manifest_version=1,
        manifest_id="snap-1",
        tenant_id=TENANT,
        source_type=SourceType.CNES_LOCAL,
        file_subtype="CNES_VINCULO",
        competencia=job["competencia"],
        agent_id=agent_id,
        agent_version="1.0.0",
        schema_version="cnes-profissional-v1",
        snapshot_mode=SnapshotMode.FULL,
        snapshot_id="snap-1",
        base_snapshot_id=None,
        sequence=1,
        previous_manifest_sha256=None,
        object_sha256=sha256(BODY).hexdigest(),
        row_count=1,
        size_bytes=len(BODY),
        object_key=key,
        created_at=datetime.now(UTC),
    )


def _deliver_raw(client: TestClient, cert_pem: str, agent_id: str) -> Any:
    headers = cert_header(cert_pem)
    claimed = client.get("/api/v1/edge/jobs/next", headers=headers)
    assert claimed.status_code == 200, claimed.text
    job = claimed.json()
    raw = _manifest(job, agent_id)
    uploaded = client.put(
        f"/api/v1/edge/jobs/{job['job_id']}/raw-object",
        content=BODY,
        headers=headers
        | {
            "X-Fencing-Token": str(job["fencing_token"]),
            "X-Object-Key": raw.object_key,
            "Content-Type": "application/octet-stream",
        },
    )
    assert uploaded.status_code == 200, uploaded.text
    return client.post(
        "/api/v1/edge/raw-manifests",
        headers=headers,
        json={
            "job_id": job["job_id"],
            "fencing_token": job["fencing_token"],
            "manifest": raw.model_dump(mode="json"),
        },
    )


def test_fluxo_aws_provisiona_rotaciona_e_aceita_manifesto_raw(stack: SimpleNamespace) -> None:
    client = stack.client
    body = provision(client, access_token(client, _activate(client)))
    identity = whoami(client, body["cert_pem"])
    assert identity.status_code == 200, identity.text
    agent_id = identity.json()["agent_id"]
    rotated = rotate(client, body["cert_pem"])
    assert rotated.status_code == 200, rotated.text
    _seed_job(stack.control_plane, agent_id)

    accepted = _deliver_raw(client, rotated.json()["cert_pem"], agent_id)

    assert accepted.status_code in {200, 201}, accepted.text


def test_header_de_cert_de_cidr_nao_confiavel_e_recusado_no_aws(stack: SimpleNamespace) -> None:
    body = provision(stack.client, access_token(stack.client, _activate(stack.client)))
    with TestClient(stack.client.app, client=UNTRUSTED_PEER) as untrusted:
        response = whoami(untrusted, body["cert_pem"])
    assert response.status_code == 401
    assert response.json()["error"] == "invalid_token"


def test_tenant_slug_ativa_e_provisiona_agente_no_aws(stack: SimpleNamespace) -> None:
    slug = TenantId("consorcio-alta-paulista_2")
    _seed_tenant(stack.control_plane, slug)
    body = provision(stack.client, access_token(stack.client, _activate(stack.client, slug)))
    identity = whoami(stack.client, body["cert_pem"])
    assert identity.status_code == 200, identity.text
    assert identity.json()["tenant_id"] == slug


_LEAD = {
    "name": "Pessoa",
    "email": "pessoa@example.org",
    "interest": "pilot",
    "privacy_notice_version": "1",
}


def test_lead_publico_aws_responde_202_e_grava_na_tabela(stack: SimpleNamespace) -> None:
    response = stack.client.post("/api/v1/public/leads", json=_LEAD)
    assert response.status_code == 202
    items = stack.dynamodb.query(
        TableName=stack.table,
        KeyConditionExpression="pk = :pk",
        ExpressionAttributeValues={":pk": {"S": "PUBLIC_LEADS"}},
    )["Items"]
    assert [item["email"]["S"] for item in items] == ["pessoa@example.org"]


def test_lead_publico_aws_responde_503_sem_tabela(stack: SimpleNamespace) -> None:
    stack.dynamodb.delete_table(TableName=stack.table)
    response = stack.client.post("/api/v1/public/leads", json=_LEAD)
    assert response.status_code == 503
    assert response.json() == {"detail": "leads_unavailable"}
