"""Perfil aws pós-cutover: URL de serving expira e nenhum write sai dos recursos do perfil."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any, cast
from unittest.mock import patch

import httpx
import pytest

from cnes_domain.control_plane.enums import RunState
from cnes_domain.outbox_dispatcher import DispatchResult, dispatch_once
from cnes_infra.aws.processor_settings import AwsAuditDispatchSettings
from data_processor.aws_composition import build_aws_audit_runtime
from tests.acceptance._aws_acceptance import build_aws_runtime, drive_waves, read_serving
from tests.integration.aws._doubles import RecordingSession
from tests.integration.aws._harness import (
    DATASET,
    TENANT,
    launch_frozen_cnes_run,
    publish_version,
    runtime_values,
    seed_membership,
)

if TYPE_CHECKING:
    from boto3.session import Session
    from fastapi.testclient import TestClient

    from tests.integration.aws._harness import AwsTestRuntime, EmulatorResources

pytestmark = [pytest.mark.dynamodb_local, pytest.mark.s3_integration]

_OVERVIEW = "/api/v1/dashboard/serving/cnes/overview"
_RETIRED_ROUTES = (
    "/api/v1/jobs/upload-url",
    "/api/v1/jobs/register",
    "/api/v1/jobs/job-1/fail",
    "/api/v1/extractions/enqueue",
    "/api/v1/admin/reap-leases",
)
_WRITES: dict[str, frozenset[str]] = {
    "dynamodb": frozenset(
        {
            "PutItem",
            "UpdateItem",
            "DeleteItem",
            "BatchWriteItem",
            "TransactWriteItems",
        }
    ),
    "s3": frozenset(
        {
            "PutObject",
            "CopyObject",
            "DeleteObject",
            "DeleteObjects",
            "CreateMultipartUpload",
            "UploadPart",
            "CompleteMultipartUpload",
            "PutObjectRetention",
            "PutObjectLegalHold",
        }
    ),
}
_TENANT_PREFIXES = frozenset({"raw", "tmp", "normalized", "reconciliation", "serving", "audit"})
_USER = "user-mig015"

type Write = tuple[str, str, str]


class _WriteRecordingSession(RecordingSession):
    """Sessão do processo que anota serviço pedido e todo write na fronteira do botocore."""

    def __init__(self, resources: EmulatorResources) -> None:
        base = RecordingSession.for_emulator(resources.audit_bucket)
        super().__init__(base._delegate, resources.audit_bucket)
        self.requested: set[str] = set()
        self.writes: list[Write] = []

    def _wrap(self, service_name: str, client: Any) -> Any:
        self.requested.add(service_name)
        client.meta.events.register("before-parameter-build", self._record)
        return super()._wrap(service_name, client)

    def _record(self, params: dict[str, Any], model: Any, **_: Any) -> None:
        service = model.service_model.service_name
        if model.name in _WRITES.get(service, frozenset()):
            self.writes.extend(_targets(service, model.name, params))


def _dynamodb_tables(operation: str, params: dict[str, Any]) -> list[str]:
    if operation == "BatchWriteItem":
        return list(params["RequestItems"])
    if operation == "TransactWriteItems":
        return [action["TableName"] for item in params["TransactItems"] for action in item.values()]
    return [params["TableName"]]


def _targets(service: str, operation: str, params: dict[str, Any]) -> list[Write]:
    if service == "dynamodb":
        return [(service, table, "") for table in _dynamodb_tables(operation, params)]
    if operation == "DeleteObjects":
        keys = [item["Key"] for item in params["Delete"]["Objects"]]
        return [(service, params["Bucket"], key) for key in keys]
    return [(service, params["Bucket"], params["Key"])]


def _tenant_scoped(key: str) -> bool:
    prefix, _, rest = key.partition("/")
    owner = rest.partition("/")[0]
    return prefix in _TENANT_PREFIXES and (
        owner == TENANT or (prefix == "audit" and owner == ".event-id")
    )


def _envelope(client: TestClient) -> dict[str, Any]:
    response = client.get(
        _OVERVIEW,
        headers={"Authorization": f"Bearer {_USER}", "X-Tenant-Id": TENANT},
    )
    assert response.status_code == 200, response.text
    return response.json()


def test_url_assinada_vencida_e_recusada_pelo_s3(
    aws_runtime: AwsTestRuntime,
    serving_client: TestClient,
) -> None:
    seed_membership(aws_runtime, TENANT, _USER)
    publish_version(aws_runtime, "run-a")
    fresh = _envelope(serving_client)
    issued = datetime.now(UTC).replace(tzinfo=None) - timedelta(seconds=fresh["expires_in"] + 60)
    with patch("botocore.auth.get_current_datetime", return_value=issued):
        stale = _envelope(serving_client)

    with httpx.Client(trust_env=False, follow_redirects=False) as s3:
        valid, expired = s3.get(fresh["url"]), s3.get(stale["url"])

    assert (fresh["version_id"], stale["version_id"]) == ("run-a", "run-a")
    assert fresh["expires_in"] == 300
    assert (valid.status_code, valid.json()) == (200, {"schema_version": "cnes-serving-v1"})
    assert expired.status_code == 403
    assert "Request has expired" in expired.text


def test_rotas_de_ingestao_legada_nao_existem_mais(serving_client: TestClient) -> None:
    paths = set(serving_client.get("/openapi.json").json()["paths"])

    responses = {path: serving_client.post(path, json={}).status_code for path in _RETIRED_ROUTES}

    assert responses == dict.fromkeys(_RETIRED_ROUTES, 404)
    assert paths.isdisjoint(_RETIRED_ROUTES)
    assert not [path for path in paths if path.startswith(("/api/v1/jobs", "/api/v1/extractions"))]


def test_run_completo_so_escreve_nos_recursos_do_perfil(aws_runtime: AwsTestRuntime) -> None:
    resources = aws_runtime.resources
    session = _WriteRecordingSession(resources)
    runtime = build_aws_runtime(resources, aws_runtime.clock, session)
    audit = build_aws_audit_runtime(
        AwsAuditDispatchSettings.from_mapping(runtime_values(resources)),
        cast("Session", session),
        runtime.clock.now,
    )

    final, _ = drive_waves(runtime, launch_frozen_cnes_run(runtime))
    delivered = dispatch_once(audit.control_plane, audit.sink, runtime.clock.now())
    seed_membership(runtime, TENANT, _USER)
    version_id, _ = read_serving(runtime, DATASET, "overview", _USER)

    assert (final.state, version_id) == (RunState.PUBLISHED, final.run_id)
    assert delivered.delivered > 0
    assert delivered == DispatchResult(delivered=delivered.delivered, failed=0)
    assert session.requested <= {"dynamodb", "s3", "stepfunctions"}
    tables = {target for service, target, _ in session.writes if service == "dynamodb"}
    buckets = {target for service, target, _ in session.writes if service == "s3"}
    assert tables == {resources.table_name}
    assert buckets == {resources.data_bucket, resources.audit_bucket}
    keys = [key for service, _, key in session.writes if service == "s3"]
    assert [key for key in keys if not _tenant_scoped(key)] == []
