"""Teste da rota GET /api/v1/agents/whoami e da remoção de /agents/status."""

from collections.abc import Iterator

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from central_api.agent_auth import AgentCertIdentity, require_agent_cert
from central_api.app import create_app


@pytest.fixture
def app(local_profile_env) -> FastAPI:
    del local_profile_env
    return create_app()


@pytest.fixture
def client(app: FastAPI) -> Iterator[TestClient]:
    with TestClient(app) as test_client:
        yield test_client
    app.dependency_overrides.clear()


def test_whoami_rejeita_requisicao_sem_certificado(client: TestClient) -> None:
    resp = client.get("/api/v1/agents/whoami")
    assert resp.status_code == 401
    assert resp.json()["error"] == "invalid_token"


def test_whoami_retorna_identidade_do_certificado(app: FastAPI, client: TestClient) -> None:
    app.dependency_overrides[require_agent_cert] = lambda: AgentCertIdentity(
        tenant_id="354130", agent_id="agent-1", machine_id="a1b2c3d4",
    )
    resp = client.get("/api/v1/agents/whoami")
    assert resp.status_code == 200
    assert resp.json() == {"tenant_id": "354130", "agent_id": "agent-1", "machine_id": "a1b2c3d4"}


def test_status_agregado_de_agentes_nao_existe_mais(client: TestClient) -> None:
    assert client.get("/api/v1/agents/status", params={"tenant_id": "354130"}).status_code == 404
