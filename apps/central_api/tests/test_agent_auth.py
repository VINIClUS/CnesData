"""Testes da identidade mTLS do Edge Agent (agent_auth)."""

from __future__ import annotations

import base64
import datetime as dt
from unittest.mock import MagicMock

import pytest
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.x509.oid import NameOID

from central_api.http.agent_auth import (
    AgentCertIdentity,
    edge_identity_from_cert,
    require_agent_cert,
)
from central_api.schemas.raw_api import EdgeIdentity
from cnes_domain.auth.certificates import CertificateKey, CertificateStoreUnavailable
from cnes_domain.auth.refresh_tokens import RefreshTokenInvalid, RefreshTokenUnavailable
from cnes_domain.kernel.tenant import get_tenant_id
from cnes_domain.kernel.types import TenantId
from cnes_infra.auth import CertAuthority
from cnes_infra.auth.errors import OAuthError

_PROXY = "172.20.0.2"
_LEGACY_AGENT_OID = x509.ObjectIdentifier("1.3.6.1.4.1.99999.1.2")
_LEGACY_TENANT_OID = x509.ObjectIdentifier("1.3.6.1.4.1.99999.1.1")


def _root_ca() -> tuple[bytes, bytes]:
    key = ec.generate_private_key(ec.SECP256R1())
    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "agent-auth-ca")])
    now = dt.datetime.now(dt.UTC)
    cert = (
        x509.CertificateBuilder()
        .subject_name(name)
        .issuer_name(name)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - dt.timedelta(minutes=1))
        .not_valid_after(now + dt.timedelta(days=1))
        .add_extension(x509.BasicConstraints(ca=True, path_length=None), critical=True)
        .sign(key, hashes.SHA256())
    )
    key_pem = key.private_bytes(
        serialization.Encoding.PEM,
        serialization.PrivateFormat.PKCS8,
        serialization.NoEncryption(),
    )
    return cert.public_bytes(serialization.Encoding.PEM), key_pem


def _authority() -> CertAuthority:
    cert_pem, key_pem = _root_ca()
    return CertAuthority(root_cert_pem=cert_pem, root_key_pem=key_pem)


def _leaf(ca: CertAuthority, machine_id: str = "a1b2c3d4") -> x509.Certificate:
    key = ec.generate_private_key(ec.SECP256R1())
    csr = (
        x509.CertificateSigningRequestBuilder()
        .subject_name(x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, machine_id)]))
        .sign(key, hashes.SHA256())
        .public_bytes(serialization.Encoding.PEM)
    )
    pem = ca.issue_cert(csr_pem=csr, agent_id="agent-1", tenant_id=TenantId("354130"))
    return x509.load_pem_x509_certificate(pem)


def _legacy_leaf(root: tuple[bytes, bytes]) -> x509.Certificate:
    ca_cert = x509.load_pem_x509_certificate(root[0])
    ca_key = serialization.load_pem_private_key(root[1], password=None)
    assert isinstance(ca_key, ec.EllipticCurvePrivateKey)
    key = ec.generate_private_key(ec.SECP256R1())
    now = dt.datetime.now(dt.UTC)
    return (
        x509.CertificateBuilder()
        .subject_name(x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "a1b2c3d4")]))
        .issuer_name(ca_cert.subject)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - dt.timedelta(minutes=1))
        .not_valid_after(now + dt.timedelta(days=1))
        .add_extension(
            x509.UnrecognizedExtension(_LEGACY_TENANT_OID, b"354130"),
            critical=False,
        )
        .add_extension(
            x509.UnrecognizedExtension(_LEGACY_AGENT_OID, b"agent-1"),
            critical=False,
        )
        .sign(ca_key, hashes.SHA256())
    )


def _request(  # noqa: PLR0913
    ca: CertAuthority | None,
    cert: x509.Certificate | None,
    *,
    peer: str = _PROXY,
    serial_active: bool = True,
    refresh_active: bool = True,
) -> MagicMock:
    headers = {}
    if cert is not None:
        der = cert.public_bytes(serialization.Encoding.DER)
        headers["X-SSL-Client-Cert"] = base64.b64encode(der).decode()
    certificates = MagicMock()
    certificates.is_active.return_value = serial_active
    refresh = MagicMock()
    refresh.has_active_for_agent.return_value = refresh_active
    req = MagicMock()
    req.headers = headers
    req.client.host = peer
    req.app.state.cert_authority = ca
    req.app.state.certificates = certificates
    req.app.state.refresh_tokens = refresh
    return req


@pytest.fixture(autouse=True)
def _proxy_allowlist(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("TRUSTED_PROXY_CIDRS", "172.16.0.0/12")


def _assert_oauth(req: MagicMock, code: str, status: int = 401) -> None:
    with pytest.raises(OAuthError) as exc:
        require_agent_cert(req)
    assert exc.value.code == code
    assert exc.value.status_code == status


def test_retorna_identidade_do_cert_valido_e_fixa_tenant():
    ca = _authority()
    identity = require_agent_cert(_request(ca, _leaf(ca)))
    assert identity == AgentCertIdentity(
        tenant_id=TenantId("354130"),
        agent_id="agent-1",
        machine_id="a1b2c3d4",
    )
    assert get_tenant_id() == "354130"


def test_rejeita_header_forjado_vindo_de_peer_fora_da_allowlist():
    ca = _authority()
    _assert_oauth(_request(ca, _leaf(ca), peer="203.0.113.7"), "invalid_token")


def test_rejeita_header_quando_allowlist_vazia(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setenv("TRUSTED_PROXY_CIDRS", "")
    ca = _authority()
    _assert_oauth(_request(ca, _leaf(ca)), "invalid_token")


def test_rejeita_requisicao_sem_certificado():
    _assert_oauth(_request(_authority(), None), "invalid_token")


def test_rejeita_cert_emitido_por_outra_ca():
    _assert_oauth(_request(_authority(), _leaf(_authority())), "invalid_token")


def test_retorna_503_quando_ca_nao_configurada():
    cert = _leaf(_authority())
    req = _request(None, cert)
    _assert_oauth(req, "temporarily_unavailable", status=503)
    with pytest.raises(OAuthError) as exc:
        require_agent_cert(req)
    assert exc.value.description == "cert_authority_unavailable"


def test_rejeita_cert_com_serial_revogado_ou_desconhecido():
    ca = _authority()
    leaf = _leaf(ca)
    req = _request(ca, leaf, serial_active=False)
    _assert_oauth(req, "cert_revoked")
    key, fingerprint, now = req.app.state.certificates.is_active.call_args.args
    assert key == CertificateKey(
        tenant_id=TenantId("354130"),
        agent_id="agent-1",
        serial=format(leaf.serial_number, "x"),
    )
    assert fingerprint == leaf.fingerprint(hashes.SHA256()).hex()
    assert now.tzinfo is dt.UTC
    req.app.state.refresh_tokens.has_active_for_agent.assert_not_called()


def test_rejeita_agente_sem_refresh_token_ativo():
    ca = _authority()
    req = _request(ca, _leaf(ca), refresh_active=False)
    _assert_oauth(req, "agent_revoked")
    agent_id, context = req.app.state.refresh_tokens.has_active_for_agent.call_args.args
    assert (agent_id, context.tenant_id) == ("agent-1", "354130")


def test_agente_com_identidade_fora_do_contrato_de_refresh_e_revogado():
    ca = _authority()
    req = _request(ca, _leaf(ca))
    req.app.state.refresh_tokens.has_active_for_agent.side_effect = RefreshTokenInvalid("x")
    _assert_oauth(req, "agent_revoked")


@pytest.mark.parametrize(
    ("store", "error"),
    [
        ("certificates", CertificateStoreUnavailable()),
        ("refresh_tokens", RefreshTokenUnavailable("x")),
    ],
)
def test_registro_indisponivel_responde_503(store: str, error: Exception):
    ca = _authority()
    req = _request(ca, _leaf(ca))
    method = "is_active" if store == "certificates" else "has_active_for_agent"
    getattr(getattr(req.app.state, store), method).side_effect = error
    with pytest.raises(OAuthError) as exc:
        require_agent_cert(req)
    assert (exc.value.status_code, exc.value.description) == (503, "agent_store_unavailable")


def test_edge_identity_usa_tenant_agent_e_sha256_do_der():
    ca = _authority()
    leaf = _leaf(ca)
    identity = edge_identity_from_cert(_request(ca, leaf))
    assert identity == EdgeIdentity(
        tenant_id=TenantId("354130"),
        agent_id="agent-1",
        certificate_fingerprint=leaf.fingerprint(hashes.SHA256()).hex(),
    )


def test_edge_identity_rejeita_peer_fora_da_allowlist():
    ca = _authority()
    with pytest.raises(OAuthError) as exc:
        edge_identity_from_cert(_request(ca, _leaf(ca), peer="203.0.113.7"))
    assert exc.value.code == "invalid_token"


def test_edge_identity_rejeita_cert_revogado():
    ca = _authority()
    with pytest.raises(OAuthError) as exc:
        edge_identity_from_cert(_request(ca, _leaf(ca), serial_active=False))
    assert exc.value.code == "cert_revoked"


def test_rejeita_cert_legado_do_placeholder_99999_com_401():
    root = _root_ca()
    ca = CertAuthority(root_cert_pem=root[0], root_key_pem=root[1])
    leaf = _legacy_leaf(root)
    _assert_oauth(_request(ca, leaf), "invalid_token")
    with pytest.raises(OAuthError) as exc:
        edge_identity_from_cert(_request(ca, leaf))
    assert (exc.value.code, exc.value.status_code) == ("invalid_token", 401)
