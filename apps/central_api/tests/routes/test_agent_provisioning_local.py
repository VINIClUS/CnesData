"""Provisionamento de agente no perfil local: device flow, cert, whoami e rotação em SQLite."""
from __future__ import annotations

import os
import sqlite3
from contextlib import closing
from typing import TYPE_CHECKING

import pytest
from fastapi.testclient import TestClient

from central_api.app import create_app
from central_api.bootstrap import bootstrap_user
from cnes_domain.profiles import local_state_db, parse_profile

from .agent_flow import (
    PROXY_PEER,
    TENANT,
    UNTRUSTED_PEER,
    access_token,
    leaf_fingerprint,
    provision,
    rotate,
    whoami,
)

if TYPE_CHECKING:
    from collections.abc import Iterator
    from pathlib import Path

_PASSWORD = "correct-horse-battery"  # noqa: S105
_EMAIL = "gestor@epitacio.sp.gov.br"


@pytest.fixture
def client(local_profile_env: Path) -> Iterator[TestClient]:
    del local_profile_env
    bootstrap_user(parse_profile(os.environ), _EMAIL, "user-1", "gestor", _PASSWORD)
    with TestClient(create_app(), client=PROXY_PEER) as test_client:
        login = test_client.post(
            "/api/v1/auth/local/login", json={"email": _EMAIL, "password": _PASSWORD},
        )
        assert login.status_code == 200, login.text
        yield test_client


def _activate(client: TestClient, tenant_id: str = TENANT):
    return lambda user_code: client.post(
        "/api/v1/activate/confirm", json={"user_code": user_code, "tenant_id": tenant_id},
    )


def _rows(state_db: Path, table: str) -> list[tuple[object, ...]]:
    with closing(sqlite3.connect(state_db)) as connection:
        return connection.execute(f"SELECT tenant_id, agent_id FROM {table}").fetchall()  # noqa: S608


def test_fluxo_local_provisiona_consulta_e_rotaciona_em_sqlite(
    client: TestClient, local_profile_env: Path,
) -> None:
    body = provision(client, access_token(client, _activate(client)))

    identity = whoami(client, body["cert_pem"])
    assert identity.status_code == 200, identity.text
    agent_id = identity.json()["agent_id"]
    assert identity.json()["tenant_id"] == TENANT
    rotated = rotate(client, body["cert_pem"])
    assert rotated.status_code == 200, rotated.text
    new_cert = rotated.json()["cert_pem"]
    assert leaf_fingerprint(new_cert) != leaf_fingerprint(body["cert_pem"])
    assert whoami(client, new_cert).json()["agent_id"] == agent_id
    state_db = local_state_db(local_profile_env)
    assert _rows(state_db, "provisioned_certificates") == [(TENANT, agent_id)] * 2
    assert _rows(state_db, "auth_refresh_tokens") == [(TENANT, agent_id)]


def test_header_de_cert_vindo_de_cidr_nao_confiavel_e_recusado(
    client: TestClient, local_profile_env: Path,
) -> None:
    del local_profile_env
    body = provision(client, access_token(client, _activate(client)))
    with TestClient(client.app, client=UNTRUSTED_PEER) as untrusted:
        response = whoami(untrusted, body["cert_pem"])
    assert response.status_code == 401
    assert response.json()["error"] == "invalid_token"


def test_ativacao_local_recusa_tenant_fora_da_sessao(client: TestClient) -> None:
    auth = client.post(
        "/oauth/device_authorization", json={"client_id": "agent", "scope": "agent.provision"},
    ).json()
    response = _activate(client, "999999")(auth["user_code"])
    assert response.status_code == 403
    assert response.json() == {"detail": "tenant_not_allowed"}


def test_ativacao_local_sem_sessao_responde_401(local_profile_env: Path) -> None:
    del local_profile_env
    with TestClient(create_app()) as anonymous:
        response = _activate(anonymous)("ABCD-EFGH")
    assert response.status_code == 401
    assert response.json() == {"detail": "session_required"}


_LEAD = {
    "name": "Pessoa", "email": "pessoa@example.org", "interest": "pilot",
    "privacy_notice_version": "1",
}


def test_lead_publico_local_responde_202_e_persiste_no_sqlite(
    client: TestClient, local_profile_env: Path,
) -> None:
    response = client.post("/api/v1/public/leads", json=_LEAD)
    assert response.status_code == 202
    with closing(sqlite3.connect(local_state_db(local_profile_env))) as connection:
        rows = connection.execute("SELECT email, interest FROM public_leads").fetchall()
    assert rows == [("pessoa@example.org", "pilot")]


def test_lead_publico_local_responde_503_com_armazenamento_indisponivel(
    client: TestClient, local_profile_env: Path,
) -> None:
    with closing(sqlite3.connect(local_state_db(local_profile_env))) as connection:
        connection.execute("DROP TABLE public_leads")
    response = client.post("/api/v1/public/leads", json=_LEAD)
    assert response.status_code == 503
    assert response.json() == {"detail": "leads_unavailable"}
