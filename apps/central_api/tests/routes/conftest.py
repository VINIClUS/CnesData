"""Fixtures das rotas: CA de teste, CSR e perfil local."""
from __future__ import annotations

import pytest


@pytest.fixture(scope="session")
def session_root_ca(tmp_path_factory):
    """Throwaway root CA written to disk; paths returned for env injection."""
    import datetime as dt

    from cryptography import x509
    from cryptography.hazmat.primitives import hashes, serialization
    from cryptography.hazmat.primitives.asymmetric import ec
    from cryptography.x509.oid import NameOID

    key = ec.generate_private_key(ec.SECP256R1())
    subject = x509.Name([
        x509.NameAttribute(NameOID.COMMON_NAME, "test-root-ca"),
    ])
    now = dt.datetime.now(dt.UTC)
    cert = (
        x509.CertificateBuilder()
        .subject_name(subject)
        .issuer_name(subject)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - dt.timedelta(minutes=1))
        .not_valid_after(now + dt.timedelta(days=365))
        .add_extension(x509.BasicConstraints(ca=True, path_length=None), critical=True)
        .sign(key, hashes.SHA256())
    )
    cert_pem = cert.public_bytes(serialization.Encoding.PEM)
    key_pem = key.private_bytes(
        encoding=serialization.Encoding.PEM,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption(),
    )
    base = tmp_path_factory.mktemp("ca")
    cert_path = base / "ca.crt"
    key_path = base / "ca.key"
    cert_path.write_bytes(cert_pem)
    key_path.write_bytes(key_pem)
    return cert_path, key_path


@pytest.fixture
def make_csr_pem():
    """Factory: returns a fresh EC P-256 CSR with given CN."""
    from cryptography import x509
    from cryptography.hazmat.primitives import hashes, serialization
    from cryptography.hazmat.primitives.asymmetric import ec
    from cryptography.x509.oid import NameOID

    def _make(cn: str = "agent-machine-001") -> bytes:
        key = ec.generate_private_key(ec.SECP256R1())
        csr = (
            x509.CertificateSigningRequestBuilder()
            .subject_name(x509.Name([
                x509.NameAttribute(NameOID.COMMON_NAME, cn),
            ]))
            .sign(key, hashes.SHA256())
        )
        return csr.public_bytes(serialization.Encoding.PEM)
    return _make


@pytest.fixture
def local_profile_env(session_root_ca, monkeypatch, tmp_path):
    """Perfil local com CA de teste e proxy confiável; devolve o DATA_DIR."""
    cert_path, key_path = session_root_ca
    values = {
        "PROFILE": "local",
        "TENANT_ID": "354130",
        "DATA_DIR": str(tmp_path / "data"),
        "AUTH_CA_CERT_PATH": str(cert_path),
        "AUTH_CA_KEY_PATH": str(key_path),
        "AUTH_DEVICE_VERIFICATION_URI": "https://example/activate",
        "TRUSTED_PROXY_CIDRS": "172.16.0.0/12",
    }
    for name, value in values.items():
        monkeypatch.setenv(name, value)
    return tmp_path / "data"
