"""Passos HTTP do provisionamento de agente compartilhados pelos testes de perfil."""

from __future__ import annotations

import base64
from typing import TYPE_CHECKING, Any

from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.x509.oid import NameOID

from cnes_domain.kernel.types import TenantId

if TYPE_CHECKING:
    from collections.abc import Callable

    from fastapi.testclient import TestClient

TENANT = TenantId("354130")
PROXY_PEER = ("172.20.0.2", 50000)
UNTRUSTED_PEER = ("203.0.113.7", 50000)
DEVICE_GRANT = "urn:ietf:params:oauth:grant-type:device_code"


def csr_pem(common_name: str = "agent-host-001") -> str:
    key = ec.generate_private_key(ec.SECP256R1())
    csr = (
        x509.CertificateSigningRequestBuilder()
        .subject_name(x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, common_name)]))
        .sign(key, hashes.SHA256())
    )
    return csr.public_bytes(serialization.Encoding.PEM).decode()


def cert_header(cert_pem: str) -> dict[str, str]:
    der = x509.load_pem_x509_certificate(cert_pem.encode()).public_bytes(
        serialization.Encoding.DER,
    )
    return {"X-SSL-Client-Cert": base64.b64encode(der).decode()}


def access_token(client: TestClient, activate: Callable[[str], Any]) -> str:
    auth = client.post(
        "/oauth/device_authorization",
        json={"client_id": "agent", "scope": "agent.provision"},
    ).json()
    confirmed = activate(auth["user_code"])
    assert confirmed.status_code == 200, confirmed.text
    token = client.post(
        "/oauth/token",
        data={"grant_type": DEVICE_GRANT, "device_code": auth["device_code"], "client_id": "agent"},
    )
    assert token.status_code == 200, token.text
    return token.json()["access_token"]


def provision(client: TestClient, token: str) -> dict[str, Any]:
    response = client.post(
        "/provision/cert",
        headers={"Authorization": f"Bearer {token}"},
        json={"csr_pem": csr_pem(), "machine_fingerprint": "fp:host:001"},
    )
    assert response.status_code == 200, response.text
    return response.json()


def whoami(client: TestClient, cert_pem: str) -> Any:
    return client.get("/api/v1/agents/whoami", headers=cert_header(cert_pem))


def rotate(client: TestClient, cert_pem: str) -> Any:
    return client.post(
        "/provision/cert/rotate",
        headers=cert_header(cert_pem),
        json={"csr_pem": csr_pem("agent-host-rotated")},
    )


def leaf_fingerprint(cert_pem: str) -> str:
    return x509.load_pem_x509_certificate(cert_pem.encode()).fingerprint(hashes.SHA256()).hex()
