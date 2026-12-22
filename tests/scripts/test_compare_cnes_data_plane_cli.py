"""Tests for scripts/compare_cnes_data_plane_cli.py."""

from __future__ import annotations

import hashlib
from io import BytesIO
from unittest.mock import MagicMock, patch

import pytest
from botocore.exceptions import ClientError


def _not_found_error() -> ClientError:
    return ClientError({"Error": {"Code": "NoSuchKey"}}, "GetObject")


def _make_client() -> MagicMock:
    client = MagicMock()
    client.get_object.side_effect = _not_found_error()
    client.put_object.return_value = {}
    return client


@patch("scripts.compare_cnes_data_plane_cli._local_s3_client")
def test_shadow_store_isola_prefixo_por_run(mock_build_client):
    from scripts.compare_cnes_data_plane_cli import _shadow_store

    client_a = _make_client()
    client_b = _make_client()
    mock_build_client.side_effect = [client_a, client_b]
    body = b"conteudo"
    digest = hashlib.sha256(body).hexdigest()

    store_a = _shadow_store("compare-shadow-aaaaaaaa")
    store_b = _shadow_store("compare-shadow-bbbbbbbb")

    store_a.put("foo.txt", BytesIO(body), digest)
    store_b.put("foo.txt", BytesIO(body), digest)

    key_a = client_a.put_object.call_args.kwargs["Key"]
    key_b = client_b.put_object.call_args.kwargs["Key"]

    assert key_a == "compare-cnes-data-plane/compare-shadow-aaaaaaaa/foo.txt"
    assert key_b == "compare-cnes-data-plane/compare-shadow-bbbbbbbb/foo.txt"
    assert key_a != key_b


def test_cliente_local_exige_credenciais_explicitas(monkeypatch):
    from scripts.compare_cnes_data_plane_cli import _local_s3_client

    monkeypatch.delenv("AWS_ACCESS_KEY_ID", raising=False)
    monkeypatch.delenv("AWS_SECRET_ACCESS_KEY", raising=False)

    with pytest.raises(ValueError, match="aws_credentials=missing"):
        _local_s3_client("http://localhost:4566")


def test_cliente_local_assina_sigv4_com_path_style(monkeypatch):
    from scripts.compare_cnes_data_plane_cli import _local_s3_client

    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "test")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "test")

    client = _local_s3_client("http://localhost:4566")

    assert client.meta.endpoint_url == "http://localhost:4566"
    assert client.meta.config.signature_version == "s3v4"
    assert client.meta.config.s3 == {"addressing_style": "path"}


def test_cliente_sem_endpoint_usa_cadeia_padrao_sem_exigir_chave(monkeypatch):
    from scripts.compare_cnes_data_plane_cli import _local_s3_client

    monkeypatch.delenv("AWS_ACCESS_KEY_ID", raising=False)
    monkeypatch.delenv("AWS_SECRET_ACCESS_KEY", raising=False)

    client = _local_s3_client(None)

    assert client.meta.config.signature_version == "s3v4"
    assert client.meta.config.s3 == {"addressing_style": "virtual"}
    assert client.meta.endpoint_url.startswith("https://s3.")
