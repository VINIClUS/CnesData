"""Chamadas boto3 de cada rota de produção da API, sob moto e com a política de produção."""

from __future__ import annotations

import json
import re
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime
from hashlib import sha256
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast
from unittest.mock import patch
from urllib.parse import urlsplit
from uuid import uuid4

import boto3
from botocore.client import BaseClient
from botocore.exceptions import ClientError
from fastapi.testclient import TestClient
from moto import mock_aws

from apps.central_api.tests.routes.agent_flow import DEVICE_GRANT, cert_header, csr_pem
from apps.central_api.tests.routes.test_pointer_only_cutover import (
    Publication,
    _publish_command,
    _publishing_run,
    _stage_objects,
)
from central_api.http.ratelimit import limiter
from cnes_contracts import RawManifest, SnapshotMode, SourceType, manifest_sha256
from cnes_domain.control_plane.access_requests import NewAccessRequest
from cnes_domain.control_plane.entities import Membership, Tenant
from cnes_domain.control_plane.enums import RunState
from cnes_domain.kernel.types import TenantId
from cnes_infra import config
from cnes_infra.auth import OidcPrincipal
from cnes_infra.control_plane_store.dynamodb_access_requests import DynamoDBAccessRequests
from cnes_infra.control_plane_store.dynamodb_adapter import DynamoDBControlPlane
from cnes_infra.object_store import S3ObjectStore
from packages.cnes_infra.tests.aws.production_values import PRODUCTION_VALUES
from packages.cnes_infra.tests.billing.revocation_support import create_named_table

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator

FIXTURE = Path(__file__).parents[3] / "tests/production/infra/_api_route_calls.json"
STATE_MACHINE = (
    Path(__file__).parents[3]
    / "packages/cnes_infra/tests/fixtures/step_functions/production_public_ip.json"
)
TENANT = TenantId("354130")
SUBJECT = "user-1"
REQUESTER = "user-2"
SEEDED_REASON = "Pedido semeado"
TOKEN = "valid-token"  # noqa: S105
ADMIN = "admin-token"
PEER = ("10.241.73.2", 50000)
BODY = b"parquet-bytes"
COMPETENCIA = "2026-01"
MANIFESTS = "POST /api/v1/edge/raw-manifests"
SERVING = "GET /api/v1/dashboard/serving/{dataset}/{document}"
DASHBOARD_READS = {
    "/api/v1/dashboard/competences": {"dataset": "cnes"},
    "/api/v1/dashboard/runs": {"limit": "20"},
    "/api/v1/dashboard/sources": {"competencia": COMPETENCIA},
}
_HEX = re.compile(r"(?<=#)[0-9a-f]+(?=#|$)")
_TRANSACT = {
    "Put": "PutItem",
    "Update": "UpdateItem",
    "Delete": "DeleteItem",
    "ConditionCheck": "ConditionCheckItem",
    "Get": "GetItem",
}


@dataclass(frozen=True, slots=True)
class Call:
    route: str
    service: str
    operation: str
    request: dict[str, Any]


@dataclass
class Recorder:
    route: str = "seed"
    calls: list[Call] = field(default_factory=list)

    @contextmanager
    def step(self, route: str) -> Iterator[None]:
        self.route = route
        try:
            yield
        finally:
            self.route = "idle"

    def record(self, service: str, operation: str, request: dict[str, Any]) -> None:
        if self.route != "seed":
            self.calls.append(Call(self.route, service, operation, dict(request)))


@dataclass(frozen=True, slots=True)
class Delivery:
    key: str
    snapshot: str
    mode: SnapshotMode
    base: RawManifest | None = None


class _Verifier:
    userinfo_endpoint: str | None = None

    def __init__(self, *_: object) -> None:
        pass

    def verify(self, token: str) -> OidcPrincipal:
        assert token == TOKEN
        issuer = PRODUCTION_VALUES["OIDC_ISSUER"]
        return OidcPrincipal(issuer=issuer, subject=SUBJECT, email=None, display_name=None)


def _step_functions(operation: str) -> dict[str, Any]:
    if operation != "DescribeStateMachine":
        raise AssertionError(f"step_functions_unexpected operation={operation}")
    return {"type": "STANDARD", "definition": STATE_MACHINE.read_text(encoding="utf-8")}


def _environment(ca: tuple[Path, Path]) -> dict[str, str]:
    return dict(PRODUCTION_VALUES) | {
        "AWS_ACCESS_KEY_ID": "testing",
        "AWS_SECRET_ACCESS_KEY": "testing",
        "AWS_EC2_METADATA_DISABLED": "true",
        "AUTH_CA_CERT_PATH": str(ca[0]),
        "AUTH_CA_KEY_PATH": str(ca[1]),
        "AUTH_DEVICE_VERIFICATION_URI": "https://cnesdata.com.br/activate",
        "TRUSTED_PROXY_CIDRS": "10.241.73.0/24",
        "ADMIN_TOKEN": ADMIN,
    }


def _seed() -> None:
    region, bucket = PRODUCTION_VALUES["AWS_REGION"], PRODUCTION_VALUES["AWS_DATA_BUCKET"]
    table = PRODUCTION_VALUES["AWS_CONTROL_PLANE_TABLE"]
    ddb = boto3.client("dynamodb", region_name=region)
    s3 = boto3.client("s3", region_name=region)
    create_named_table(ddb, table)
    location: Any = {"LocationConstraint": region}
    s3.create_bucket(Bucket=bucket, CreateBucketConfiguration=location)
    now = datetime.now(UTC)
    control = DynamoDBControlPlane(ddb, table, lambda: now)
    control.put_tenant(Tenant(tenant_id=TENANT, municipality_name="Epitácio", created_at=now))
    control.put_membership(
        Membership(
            tenant_id=TENANT,
            user_id=SUBJECT,
            role="gestor",
            created_at=now,
            oidc_issuer=PRODUCTION_VALUES["OIDC_ISSUER"],
        )
    )
    DynamoDBAccessRequests(ddb, table, lambda: now, uuid4).create(
        NewAccessRequest(
            tenant_id=TENANT,
            user_id=REQUESTER,
            oidc_issuer=PRODUCTION_VALUES["OIDC_ISSUER"],
            email=None,
            name=None,
            reason=SEEDED_REASON,
        )
    )
    publication = Publication("cnes", "trace-run", expected=None)
    _stage_objects(S3ObjectStore(s3, bucket), publication)
    control.put_run(_publishing_run(publication))
    control.publish_dataset(_publish_command(publication))
    failed = Publication("sia", "trace-failed-run", expected=None)
    control.put_run(_publishing_run(failed).model_copy(update={"state": RunState.FAILED}))


def _absent(error: ClientError) -> bool:
    return error.response.get("Error", {}).get("Code") in {"NoSuchKey", "404"}


@contextmanager
def recorded_api(
    ca: tuple[Path, Path], seed: Callable[[], None] | None = None
) -> Iterator[tuple[TestClient, Recorder]]:
    """Returns: TestClient do app aws de produção e o gravador das chamadas boto3."""
    recorder = Recorder()
    original = cast("Any", BaseClient)._make_api_call

    def call(client: Any, operation: str, request: dict[str, Any]) -> Any:
        service = client.meta.service_model.service_name
        recorder.record(service, operation, request)
        if service == "stepfunctions":
            return _step_functions(operation)
        try:
            return original(client, operation, request)
        except ClientError as error:
            if service == "s3" and operation == "GetObject" and _absent(error):
                recorder.record("s3", "ListBucket", {"Prefix": request["Key"]})
            raise

    with (
        patch.dict("os.environ", _environment(ca), clear=True),
        mock_aws(),
        patch.object(BaseClient, "_make_api_call", call),
        patch("central_api.deps.production_policy_enabled", lambda _: False),
        patch("central_api.deps.OidcVerifier", _Verifier),
        patch("central_api.app.init_telemetry"),
        patch.object(config, "ADMIN_TOKEN", ADMIN),
    ):
        limiter.reset()
        (seed or _seed)()
        recorder.route = "startup"
        from central_api.app import create_app

        with TestClient(create_app(), client=PEER) as client:
            recorder.route = "idle"
            yield client, recorder


def _bearer() -> dict[str, str]:
    return {"Authorization": f"Bearer {TOKEN}", "X-Tenant-Id": TENANT}


def _checked(response: Any, *expected: int) -> Any:
    assert response.status_code in expected, (response.status_code, response.text)
    return response


def _provision(client: TestClient, recorder: Recorder) -> dict[str, Any]:
    with recorder.step("POST /oauth/device_authorization"):
        auth = _checked(
            client.post(
                "/oauth/device_authorization",
                json={"client_id": "agent", "scope": "agent.provision"},
            ),
            200,
        ).json()
    with recorder.step("POST /api/v1/activate/confirm"):
        _checked(
            client.post(
                "/api/v1/activate/confirm",
                headers=_bearer(),
                json={"user_code": auth["user_code"], "tenant_id": TENANT},
            ),
            200,
        )
    with recorder.step("POST /oauth/token"):
        token = _checked(
            client.post(
                "/oauth/token",
                data={
                    "grant_type": DEVICE_GRANT,
                    "device_code": auth["device_code"],
                    "client_id": "agent",
                },
            ),
            200,
        ).json()["access_token"]
    with recorder.step("POST /provision/cert"):
        return _checked(
            client.post(
                "/provision/cert",
                headers={"Authorization": f"Bearer {token}"},
                json={"csr_pem": csr_pem(), "machine_fingerprint": "fp:host:001"},
            ),
            200,
        ).json()


def _manifest(agent_id: str, delivery: Delivery) -> RawManifest:
    base = delivery.base
    return RawManifest(
        manifest_version=1,
        manifest_id=delivery.snapshot,
        tenant_id=TENANT,
        source_type=SourceType.CNES_LOCAL,
        file_subtype="CNES_VINCULO",
        competencia=COMPETENCIA,
        agent_id=agent_id,
        agent_version="1.0.0",
        schema_version="cnes-profissional-v1",
        snapshot_mode=delivery.mode,
        snapshot_id=delivery.snapshot,
        base_snapshot_id=None if base is None else base.snapshot_id,
        sequence=1 if base is None else base.sequence + 1,
        previous_manifest_sha256=None if base is None else manifest_sha256(base),
        object_sha256=sha256(BODY).hexdigest(),
        row_count=1,
        size_bytes=len(BODY),
        object_key=f"raw/{TENANT}/CNES_LOCAL/{COMPETENCIA}/{delivery.snapshot}/data.parquet",
        created_at=datetime.now(UTC),
    )


def _claim(client: TestClient, recorder: Recorder, headers: dict[str, str]) -> tuple[str, int]:
    with recorder.step("GET /api/v1/edge/jobs/next"):
        job = _checked(client.get("/api/v1/edge/jobs/next", headers=headers), 200).json()
    with recorder.step("POST /api/v1/edge/jobs/{job_id}/heartbeat"):
        renewed = _checked(
            client.post(
                f"/api/v1/edge/jobs/{job['job_id']}/heartbeat",
                headers=headers,
                json={"fencing_token": job["fencing_token"]},
            ),
            200,
        ).json()
    return job["job_id"], renewed["fencing_token"]


def _enqueue(client: TestClient, recorder: Recorder, agent_id: str, delivery: Delivery) -> None:
    with recorder.step("POST /api/v1/admin/raw-jobs/enqueue"):
        _checked(
            client.post(
                "/api/v1/admin/raw-jobs/enqueue",
                headers={"X-Admin-Token": ADMIN, "Idempotency-Key": delivery.key},
                json={
                    "tenant_id": TENANT,
                    "agent_id": agent_id,
                    "competencia": COMPETENCIA,
                    "sources": ["CNES_LOCAL"],
                    "cnes_snapshot_mode": delivery.mode.value,
                },
            ),
            201,
        )


def deliver(
    client: TestClient,
    recorder: Recorder,
    cert_pem: str,
    delivery: Delivery,
) -> tuple[Any, RawManifest]:
    """Returns: resposta do manifesto e o manifesto, depois de enqueue, claim e upload."""
    headers = cert_header(cert_pem)
    with recorder.step("GET /api/v1/agents/whoami"):
        agent_id = _checked(
            client.get("/api/v1/agents/whoami", headers=headers),
            200,
        ).json()["agent_id"]
    _enqueue(client, recorder, agent_id, delivery)
    job_id, fence = _claim(client, recorder, headers)
    raw = _manifest(agent_id, delivery)
    with recorder.step("PUT /api/v1/edge/jobs/{job_id}/raw-object"):
        _checked(
            client.put(
                f"/api/v1/edge/jobs/{job_id}/raw-object",
                content=BODY,
                headers=headers
                | {
                    "X-Fencing-Token": str(fence),
                    "X-Object-Key": raw.object_key,
                    "Content-Type": "application/octet-stream",
                },
            ),
            200,
        )
    with recorder.step(MANIFESTS):
        response = client.post(
            "/api/v1/edge/raw-manifests",
            headers=headers,
            json={
                "job_id": job_id,
                "fencing_token": fence,
                "manifest": raw.model_dump(mode="json"),
            },
        )
    return response, raw


def _read_dashboard(client: TestClient, recorder: Recorder) -> None:
    with recorder.step("GET /api/v1/dashboard/auth/me"):
        _checked(client.get("/api/v1/dashboard/auth/me", headers=_bearer()), 200)
    with recorder.step("GET /api/v1/dashboard/memberships"):
        _checked(client.get("/api/v1/dashboard/memberships", headers=_bearer()), 200)
    with recorder.step(SERVING):
        envelope = _checked(
            client.get(
                "/api/v1/dashboard/serving/cnes/overview",
                headers=_bearer(),
            ),
            200,
        ).json()
        recorder.record("s3", "GetObject", {"Key": urlsplit(envelope["url"]).path[1:]})
    for path, query in DASHBOARD_READS.items():
        with recorder.step(f"GET {path}"):
            _checked(client.get(path, headers=_bearer(), params=query), 200)


def _access_requests(client: TestClient, recorder: Recorder) -> None:
    review = "/api/v1/dashboard/access-requests"
    with recorder.step("POST /api/v1/access-requests"):
        body = {"ibge": "3550308", "reason": "Trace"}
        _checked(client.post("/api/v1/access-requests", headers=_bearer(), json=body), 201)
    with recorder.step("GET /api/v1/access-requests/mine"):
        _checked(client.get("/api/v1/access-requests/mine", headers=_bearer()), 200)
    with recorder.step(f"GET {review}"):
        pending = _checked(client.get(review, headers=_bearer()), 200).json()["items"]
    with recorder.step(f"POST {review}/{{request_id}}/decision"):
        path = f"{review}/{pending[0]['request_id']}/decision"
        _checked(client.post(path, headers=_bearer(), json={"decision": "approve"}), 200)


def _deliveries(client: TestClient, recorder: Recorder, cert_pem: str) -> None:
    full = Delivery("trace-full", "snap-1", SnapshotMode.FULL)
    accepted, base = deliver(client, recorder, cert_pem, full)
    _checked(accepted, 200, 201)
    delta = Delivery("trace-delta", "snap-2", SnapshotMode.DELTA, base)
    _checked(deliver(client, recorder, cert_pem, delta)[0], 200, 201)
    unknown = base.model_copy(update={"snapshot_id": "snap-unknown"})
    rejected = Delivery("trace-resync", "snap-3", SnapshotMode.DELTA, unknown)
    response = _checked(deliver(client, recorder, cert_pem, rejected)[0], 200, 201, 409)
    assert "BASE_UNKNOWN" in response.text, response.text


def run_routes(client: TestClient, recorder: Recorder) -> None:
    """Percorre cada rota servida em produção pela API, gravando as chamadas boto3."""
    with recorder.step("POST /api/v1/public/leads"):
        _checked(
            client.post(
                "/api/v1/public/leads",
                json={
                    "name": "Pessoa",
                    "email": "pessoa@example.org",
                    "interest": "pilot",
                    "privacy_notice_version": "1",
                },
            ),
            202,
        )
    body = _provision(client, recorder)
    with recorder.step("POST /provision/cert/rotate"):
        rotated = _checked(
            client.post(
                "/provision/cert/rotate",
                headers=cert_header(body["cert_pem"]),
                json={"csr_pem": csr_pem("agent-host-rotated")},
            ),
            200,
        ).json()
    _deliveries(client, recorder, rotated["cert_pem"])
    _read_dashboard(client, recorder)
    _access_requests(client, recorder)
    with recorder.step("GET /api/v1/billing/status"):
        _checked(client.get("/api/v1/billing/status", headers=_bearer()), 200)
    with recorder.step("GET /health/ready"):
        _checked(client.get("/health/ready"), 200)


def _dynamodb_rows(call: Call) -> list[tuple[str, str, str]]:
    request, operation = call.request, call.operation
    if operation == "Query":
        match = re.match(r"\s*\S+\s*=\s*(:\w+)", request["KeyConditionExpression"])
        assert match is not None, request["KeyConditionExpression"]
        resource = f"index/{request['IndexName']}" if "IndexName" in request else "table"
        key = request["ExpressionAttributeValues"][match.group(1)]["S"]
        return [("dynamodb:Query", resource, key)]
    if operation in {"TransactWriteItems", "TransactGetItems"}:
        items = [next(iter(item.items())) for item in request["TransactItems"]]
        return [
            (f"dynamodb:{_TRANSACT[kind]}", "table", (body.get("Key") or body["Item"])["pk"]["S"])
            for kind, body in items
        ]
    item = request.get("Key") or request["Item"]
    return [(f"dynamodb:{operation}", "table", item["pk"]["S"])]


def _rows(call: Call) -> list[tuple[str, str, str]]:
    if call.service == "dynamodb":
        return [
            (action, resource, _HEX.sub("{hex}", key))
            for action, resource, key in _dynamodb_rows(call)
        ]
    if call.service == "s3":
        key = call.request.get("Key") or call.request["Prefix"]
        resource = "bucket" if call.operation == "ListBucket" else "object"
        return [(f"s3:{call.operation}", resource, key.split("/", 1)[0] + "/{key}")]
    if call.service == "stepfunctions":
        return [(f"states:{call.operation}", "state_machine", "-")]
    return [(f"{call.service}:{call.operation}", "-", "-")]


def route_calls(recorder: Recorder) -> list[list[str]]:
    """Returns: [rota, ação IAM, recurso, leading key ou prefixo] únicos e ordenados."""
    rows = {(call.route, *row) for call in recorder.calls for row in _rows(call)}
    assert not any(row[0] == "idle" for row in rows), sorted(rows)
    return [list(row) for row in sorted(rows)]


def render(rows: list[list[str]]) -> str:
    """Returns: JSON do fixture, uma linha por chamada."""
    body = ",\n".join(f"  {json.dumps(row)}" for row in rows)
    return f"[\n{body}\n]\n"
