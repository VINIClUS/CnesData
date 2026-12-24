"""CertAuthority: load root CA + issue 90-day leaf certs."""

from __future__ import annotations

import datetime as dt
import logging
from typing import TYPE_CHECKING

from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec, rsa
from cryptography.x509.oid import ExtendedKeyUsageOID

from cnes_infra.auth.cert_extensions import (
    AGENT_ID_OID,
    TENANT_ID_OID,
    encode_extension_value,
)

if TYPE_CHECKING:
    from cnes_domain.kernel import TenantId

logger = logging.getLogger(__name__)


class CertAuthority:
    """Wraps a root CA cert + private key. Issues leaf certs for agents."""

    def __init__(self, *, root_cert_pem: bytes, root_key_pem: bytes) -> None:
        self._root_cert = x509.load_pem_x509_certificate(root_cert_pem)
        key = serialization.load_pem_private_key(root_key_pem, password=None)
        if not isinstance(key, ec.EllipticCurvePrivateKey | rsa.RSAPrivateKey):
            raise ValueError("root_key_unsupported_type")
        self._root_key: ec.EllipticCurvePrivateKey | rsa.RSAPrivateKey = key

    def issue_cert(
        self,
        *,
        csr_pem: bytes,
        agent_id: str,
        tenant_id: TenantId,
        ttl_days: int = 90,
    ) -> bytes:
        try:
            csr = x509.load_pem_x509_csr(csr_pem)
        except ValueError as exc:
            raise ValueError("csr_invalid") from exc

        if not csr.is_signature_valid:  # pragma: no cover - cryptography validates on load
            raise ValueError("csr_signature_invalid")

        now = dt.datetime.now(dt.UTC)
        builder = (
            x509.CertificateBuilder()
            .subject_name(csr.subject)
            .issuer_name(self._root_cert.subject)
            .public_key(csr.public_key())
            .serial_number(x509.random_serial_number())
            .not_valid_before(now - dt.timedelta(minutes=1))
            .not_valid_after(now + dt.timedelta(days=ttl_days))
            .add_extension(
                x509.BasicConstraints(ca=False, path_length=None),
                critical=True,
            )
            .add_extension(
                x509.KeyUsage(
                    digital_signature=True,
                    content_commitment=False,
                    key_encipherment=True,
                    data_encipherment=False,
                    key_agreement=False,
                    key_cert_sign=False,
                    crl_sign=False,
                    encipher_only=False,
                    decipher_only=False,
                ),
                critical=True,
            )
            .add_extension(
                x509.ExtendedKeyUsage([ExtendedKeyUsageOID.CLIENT_AUTH]),
                critical=False,
            )
            .add_extension(
                x509.UnrecognizedExtension(
                    TENANT_ID_OID,
                    encode_extension_value(tenant_id),
                ),
                critical=False,
            )
            .add_extension(
                x509.UnrecognizedExtension(
                    AGENT_ID_OID,
                    encode_extension_value(agent_id),
                ),
                critical=False,
            )
        )
        leaf = builder.sign(self._root_key, hashes.SHA256())
        logger.info(
            "ca_issued_cert agent_id=%s tenant_id=%s ttl_days=%d serial=%s",
            agent_id,
            tenant_id,
            ttl_days,
            leaf.serial_number,
        )
        return leaf.public_bytes(serialization.Encoding.PEM)

    @property
    def root_cert_pem(self) -> bytes:
        return self._root_cert.public_bytes(serialization.Encoding.PEM)
