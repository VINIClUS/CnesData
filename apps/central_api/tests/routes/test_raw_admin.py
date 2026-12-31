from datetime import UTC, datetime

from fastapi import FastAPI
from fastapi.testclient import TestClient

from central_api.routes import raw_admin
from cnes_infra import config
from cnes_infra.control_plane_store.dynamodb_adapter import DynamoDBControlPlane
from packages.cnes_infra.tests.aws_backend import open_dynamodb_plane


def test_enqueue_admin_exige_token_e_chave_e_reproduz(monkeypatch) -> None:
    with open_dynamodb_plane(lambda: datetime.now(UTC)) as control:
        _assert_enqueue_admin(control, monkeypatch)


def _assert_enqueue_admin(control: DynamoDBControlPlane, monkeypatch) -> None:
    monkeypatch.setattr(config, "ADMIN_TOKEN", "secret")
    app = FastAPI()
    app.include_router(raw_admin.router)
    app.dependency_overrides[raw_admin.get_control_plane] = lambda: control
    api = TestClient(app)
    path = "/api/v1/admin/raw-jobs/enqueue"
    body = {"tenant_id": "354130", "agent_id": "agent-1", "competencia": "2026-09"}

    assert api.post(path, json=body).status_code == 401
    assert api.post(path, json=body, headers={"X-Admin-Token": "secret"}).status_code == 422
    headers = {"X-Admin-Token": "secret", "Idempotency-Key": "request-1"}
    first = api.post(path, json=body, headers=headers)
    replay = api.post(path, json=body, headers=headers)
    conflict = api.post(path, json=body | {"competencia": "2026-08"}, headers=headers)

    assert first.status_code == 201
    assert len(first.json()["job_ids"]) == 10
    assert replay.json() == first.json()
    assert conflict.status_code == 409


def test_enqueue_admin_recusa_competencia_futura_com_422(monkeypatch) -> None:
    now = datetime(2026, 10, 1, 2, 59, tzinfo=UTC)
    monkeypatch.setattr(config, "ADMIN_TOKEN", "secret")
    monkeypatch.setattr(raw_admin, "_utc_now", lambda: now)
    with open_dynamodb_plane(lambda: now) as control:
        app = FastAPI()
        app.include_router(raw_admin.router)
        app.dependency_overrides[raw_admin.get_control_plane] = lambda: control

        response = TestClient(app).post(
            "/api/v1/admin/raw-jobs/enqueue",
            json={"tenant_id": "354130", "agent_id": "agent-1", "competencia": "2026-10"},
            headers={"X-Admin-Token": "secret", "Idempotency-Key": "request-1"},
        )

    assert response.status_code == 422
    assert response.json() == {"detail": "competencia_future"}
