"""Certificados e refresh coexistem na partição TENANT# com as leituras do control plane."""

import os
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import uuid4

import boto3
import pytest
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError

from cnes_domain.auth.certificates import CertificateKey, CertificateRecord
from cnes_domain.control_plane.entities import Membership, Tenant
from cnes_domain.refresh_tokens import RefreshTokenContext, RefreshTokenInput
from cnes_domain.types import TenantId
from cnes_infra.auth.dynamodb_certificates import DynamoDBCertificateRegister
from cnes_infra.auth.dynamodb_memberships import DynamoDBMembershipCandidates
from cnes_infra.auth.dynamodb_refresh_tokens import DynamoDBRefreshTokenStore
from cnes_infra.control_plane.dynamodb_adapter import DynamoDBControlPlane
from cnes_infra.control_plane.dynamodb_codec import decode_model, query_partition
from cnes_infra.control_plane.dynamodb_keys import MEMBERSHIP, tenant_partition
from packages.cnes_infra.tests.billing.revocation_support import create_named_table

pytestmark = pytest.mark.dynamodb_local

ENDPOINT = os.getenv("DYNAMODB_ENDPOINT_URL", "http://127.0.0.1:18000")
TENANT = TenantId("354130")
AGENT = "22222222-2222-4222-8222-222222222222"
USER = "user-1"
NOW = datetime(2026, 12, 6, 12, tzinfo=UTC)
FINGERPRINT = "ab" * 32


def _client() -> Any:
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


@pytest.fixture
def table() -> Any:
    client = _client()
    name = f"auth-coexistence-{uuid4().hex[:12]}"
    create_named_table(client, name)
    yield client, name
    client.delete_table(TableName=name)


def _certificate() -> CertificateRecord:
    return CertificateRecord(
        tenant_id=TENANT,
        agent_id=AGENT,
        serial="1a2b",
        certificate_fingerprint_sha256=FINGERPRINT,
        subject_cn="agent-host",
        issued_at=NOW,
        expires_at=NOW + timedelta(days=90),
    )


def _seed(client: Any, name: str) -> tuple[DynamoDBControlPlane, str]:
    control_plane = DynamoDBControlPlane(client, name, lambda: NOW)
    control_plane.put_tenant(Tenant(tenant_id=TENANT, municipality_name="Epitácio", created_at=NOW))
    control_plane.put_membership(
        Membership(tenant_id=TENANT, user_id=USER, role="gestor", created_at=NOW),
    )
    DynamoDBCertificateRegister(client, name).record(_certificate())
    refresh = DynamoDBRefreshTokenStore(client, name, lambda: "segredo-refresh")
    token = refresh.create(
        RefreshTokenInput(AGENT, TENANT, "fp:host", NOW, NOW + timedelta(days=3650)),
    )
    return control_plane, token


def test_particao_do_tenant_guarda_todas_as_entidades(table: tuple[Any, str]) -> None:
    client, name = table
    _seed(client, name)
    items = client.query(
        TableName=name,
        KeyConditionExpression="pk = :pk",
        ExpressionAttributeValues={":pk": {"S": tenant_partition(TENANT)}},
        ConsistentRead=True,
    )["Items"]
    prefixes = sorted(item["sk"]["S"].split("#")[0] for item in items)
    assert prefixes == ["CERT", "MEMBERSHIP", "REFRESH_TOKEN", "TENANT"]


def test_leituras_do_control_plane_decodificam_so_a_propria_entidade(
    table: tuple[Any, str],
) -> None:
    client, name = table
    control_plane, _ = _seed(client, name)
    assert control_plane.get_tenant(TENANT) == Tenant(
        tenant_id=TENANT,
        municipality_name="Epitácio",
        created_at=NOW,
    )
    assert control_plane.get_membership(TENANT, USER) is not None
    memberships = query_partition(client, name, tenant_partition(TENANT), f"{MEMBERSHIP}#")
    assert [decode_model(item, Membership).user_id for item in memberships] == [USER]
    assert DynamoDBMembershipCandidates(client, name).list_candidates(USER) == (TENANT,)


def test_certificado_e_refresh_seguem_validos_ao_lado_do_tenant(table: tuple[Any, str]) -> None:
    client, name = table
    _, token = _seed(client, name)
    certificates = DynamoDBCertificateRegister(client, name)
    key = CertificateKey(tenant_id=TENANT, agent_id=AGENT, serial="1a2b")
    assert certificates.get(key) == _certificate()
    assert certificates.is_active(key, FINGERPRINT, NOW + timedelta(days=1))
    refresh = DynamoDBRefreshTokenStore(client, name, lambda: "nao-usado")
    context = RefreshTokenContext(TENANT, NOW + timedelta(days=1))
    record = refresh.validate(token, context)
    assert record is not None
    assert (record.tenant_id, record.agent_id) == (TENANT, AGENT)
    assert refresh.has_active_for_agent(AGENT, context)
