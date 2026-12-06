"""Testes do limite de confiança mTLS do Caddy."""
from pathlib import Path

_CADDYFILE = Path(__file__).resolve().parents[3] / "deploy/prod/caddy/Caddyfile"


def test_caddy_api_sobrescreve_headers_do_certificado_mtls():
    config = _CADDYFILE.read_text(encoding="utf-8")

    assert config.count("mode verify_if_given") == 2
    assert config.count("map {http.request.tls.client.certificate_der_base64}") == 2
    assert config.count("header_up -X-SSL-Client-*") == 2
    assert config.count(
        "header_up X-SSL-Client-Verify {http.vars.client_verify}",
    ) == 2
    assert config.count(
        "header_up X-SSL-Client-Cert "
        "{http.request.tls.client.certificate_der_base64}",
    ) == 2
    assert "trust_pool file /etc/caddy/prod-ca.crt" in config
    assert "trust_pool file /etc/caddy/dev-ca.crt" in config
