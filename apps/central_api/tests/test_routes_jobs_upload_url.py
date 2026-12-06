"""Testes da rota POST /api/v1/jobs/upload-url."""
from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import MagicMock, patch
from uuid import uuid4

import pytest
from fastapi.testclient import TestClient


def _make_app():
    with (
        patch("central_api.app.init_telemetry"),
        patch("central_api.deps.install_rls_listener"),
        patch("central_api.deps.instrument_engine"),
        patch("central_api.deps.install_query_counter"),
        patch("central_api.deps.create_engine"),
    ):
        from central_api.app import create_app
        return create_app()


@pytest.fixture
def client(monkeypatch):
    app = _make_app()
    fake_storage = MagicMock()
    fake_storage.presigned_put.return_value = "https://minio/presigned?sig=x"
    monkeypatch.setattr(
        "central_api.routes.jobs._object_storage",
        lambda: fake_storage,
    )
    from central_api.deps import get_engine, require_edge_agent_certificate
    from central_api.schemas.raw_api import EdgeIdentity
    app.dependency_overrides[get_engine] = lambda: MagicMock()
    app.dependency_overrides[require_edge_agent_certificate] = lambda: EdgeIdentity(
        tenant_id="354130",
        agent_id="agent-1",
        certificate_fingerprint="a" * 64,
    )
    with TestClient(app, raise_server_exceptions=True) as c:
        yield c
    app.dependency_overrides.clear()


@pytest.fixture
def unauthenticated_client(monkeypatch):
    app = _make_app()
    fake_storage = MagicMock()
    fake_storage.presigned_put.return_value = "https://minio/presigned?sig=x"
    monkeypatch.setattr(
        "central_api.routes.jobs._object_storage",
        lambda: fake_storage,
    )
    from central_api.deps import get_engine
    app.dependency_overrides[get_engine] = lambda: MagicMock()
    with TestClient(app, raise_server_exceptions=True) as c:
        yield c
    app.dependency_overrides.clear()


def _valid_payload() -> dict[str, str]:
    return {
        "job_id": str(uuid4()),
        "tenant_id": "354130",
        "source_type": "CNES_LOCAL",
        "tipo_extracao": "profissionais",
        "competencia": "2026-01-01",
        "intent": "cnes_profissionais",
    }


def test_rejeita_mint_sem_certificado_do_agente(
    unauthenticated_client, monkeypatch,
):
    mint = MagicMock()
    monkeypatch.setattr(
        "central_api.routes.jobs.extractions_repo.mint_upload_url", mint,
    )
    resp = unauthenticated_client.post(
        "/api/v1/jobs/upload-url",
        headers={"X-Tenant-Id": "354130"},
        json=_valid_payload(),
    )

    assert resp.status_code == 401
    mint.assert_not_called()


def test_rejeita_register_sem_certificado_do_agente(
    unauthenticated_client, monkeypatch,
):
    register = MagicMock()
    monkeypatch.setattr("central_api.routes.jobs.extractions_repo.register", register)
    resp = unauthenticated_client.post(
        "/api/v1/jobs/register",
        headers={"X-Tenant-Id": "354130"},
        json={
            "job_id": str(uuid4()),
            "files": [{
                "minio_key": "cnes/2026-01/data.parquet.gz",
                "fato_subtype": "CNES_VINCULO",
                "size_bytes": 1,
                "sha256": "0" * 64,
            }],
        },
    )

    assert resp.status_code == 401
    register.assert_not_called()


def test_autentica_certificado_provisionado(monkeypatch):
    from central_api.deps import require_edge_agent_certificate
    from central_api.schemas.raw_api import EdgeIdentity

    cert = MagicMock(serial_number=15)
    cert.fingerprint.return_value = b"\xab" * 32
    active = SimpleNamespace(tenant_id="354130", ca_serial="f")
    repo = MagicMock()
    repo.find_active_by_agent_id.return_value = active
    request = SimpleNamespace(
        app=SimpleNamespace(
            state=SimpleNamespace(provisioned_certs=repo),
        ),
    )
    monkeypatch.setattr("central_api.deps.extract_peer_cert", lambda _: cert)
    monkeypatch.setattr("central_api.deps.read_agent_id", lambda _: "agent-1")
    monkeypatch.setattr("central_api.deps.read_tenant_id", lambda _: "354130")

    identity = require_edge_agent_certificate(request)

    assert identity == EdgeIdentity(
        tenant_id="354130",
        agent_id="agent-1",
        certificate_fingerprint="ab" * 32,
    )


def test_rejeita_mint_para_tenant_diferente_do_certificado(client, monkeypatch):
    mint = MagicMock()
    monkeypatch.setattr(
        "central_api.routes.jobs.extractions_repo.mint_upload_url", mint,
    )
    payload = _valid_payload() | {"tenant_id": "999999"}
    resp = client.post(
        "/api/v1/jobs/upload-url",
        headers={"X-Tenant-Id": "354130"},
        json=payload,
    )

    assert resp.status_code == 403
    mint.assert_not_called()


def test_aceita_request_valido(client, monkeypatch):
    job_id = str(uuid4())
    monkeypatch.setattr(
        "central_api.routes.jobs.extractions_repo.mint_upload_url",
        lambda *a, **kw: kw["job_id"],
    )
    resp = client.post(
        "/api/v1/jobs/upload-url",
        headers={"X-Tenant-Id": "354130"},
        json={
            "job_id": job_id,
            "tenant_id": "354130",
            "source_type": "CNES_LOCAL",
            "tipo_extracao": "profissionais",
            "competencia": "2026-01-01",
            "intent": "cnes_profissionais",
        },
    )
    assert resp.status_code == 201, resp.text
    body = resp.json()
    assert body["extraction_id"] == job_id
    assert body["upload_url"].startswith("https://minio/presigned")
    assert body["minio_key"].endswith(".parquet.gz")


def test_rejeita_duplicate_job_id(client, monkeypatch):
    monkeypatch.setattr(
        "central_api.routes.jobs.extractions_repo.mint_upload_url",
        lambda *a, **kw: None,
    )
    resp = client.post(
        "/api/v1/jobs/upload-url",
        headers={"X-Tenant-Id": "354130"},
        json={
            "job_id": str(uuid4()),
            "tenant_id": "354130",
            "source_type": "CNES_LOCAL",
            "tipo_extracao": "profissionais",
            "competencia": "2026-01-01",
            "intent": "cnes_profissionais",
        },
    )
    assert resp.status_code == 409


def test_rejeita_payload_invalido(client):
    resp = client.post(
        "/api/v1/jobs/upload-url",
        headers={"X-Tenant-Id": "354130"},
        json={"job_id": "not-a-uuid"},
    )
    assert resp.status_code == 422


def test_rejeita_source_intent_desconhecido(client, monkeypatch):
    resp = client.post(
        "/api/v1/jobs/upload-url",
        headers={"X-Tenant-Id": "354130"},
        json={
            "job_id": str(uuid4()),
            "tenant_id": "354130",
            "source_type": "CNES_LOCAL",
            "tipo_extracao": "profissionais",
            "competencia": "2026-01-01",
            "intent": "cnes_unknown",
        },
    )
    assert resp.status_code == 422
    assert "unsupported_source_intent" in resp.text


def test_erro_422_de_intent_desconhecido_segue_schema_httpvalidationerror(client):
    """Garante que erros 422 usem o schema HTTPValidationError documentado."""
    resp = client.post(
        "/api/v1/jobs/upload-url",
        headers={"X-Tenant-Id": "354130"},
        json={
            "job_id": str(uuid4()),
            "tenant_id": "354130",
            "source_type": "CNES_LOCAL",
            "tipo_extracao": "profissionais",
            "competencia": "2026-01-01",
            "intent": "cnes_unknown",
        },
    )
    assert resp.status_code == 422
    detail = resp.json()["detail"]
    assert isinstance(detail, list), f"detail must be a list, got {type(detail)}: {detail!r}"
    assert detail, "detail list must not be empty"
    for item in detail:
        assert set(item) >= {"loc", "msg", "type"}
        assert isinstance(item["loc"], list)
        assert isinstance(item["msg"], str)
        assert isinstance(item["type"], str)
    assert "unsupported_source_intent" in detail[0]["msg"]
