"""Posse e posição do corpo enviado por S3ObjectStore.put."""

from collections.abc import Iterator
from hashlib import sha256
from io import BytesIO
from tempfile import SpooledTemporaryFile
from typing import TYPE_CHECKING, Any, cast
from unittest.mock import MagicMock

import boto3
import pytest
from moto import mock_aws

from cnes_domain.control_plane.errors import Conflict
from cnes_infra.object_store.s3 import S3ObjectStore

if TYPE_CHECKING:
    from typing import BinaryIO

_CONTENT = b"conteudo-raw" * 1024
_DIGEST = sha256(_CONTENT).hexdigest()


class _SemSeek(BytesIO):
    def seekable(self) -> bool:
        return False


@pytest.fixture
def s3() -> Iterator[Any]:
    with mock_aws():
        client = boto3.client("s3", region_name="us-east-1")
        client.create_bucket(Bucket="bucket")
        yield client


def _stored(client: Any, key: str) -> bytes:
    return client.get_object(Bucket="bucket", Key=key)["Body"].read()


def test_envia_o_proprio_corpo_sem_copia_e_o_devolve_aberto_no_inicio() -> None:
    client = MagicMock()
    sent: list[tuple[object, bytes]] = []
    client.put_object.side_effect = lambda **request: sent.append(
        (request["Body"], request["Body"].read())
    )
    body = BytesIO(_CONTENT)

    stat = S3ObjectStore(client, "bucket").put("raw/objeto", body, _DIGEST)

    assert sent[0][0] is body
    assert sent[0][1] == _CONTENT
    assert (stat.size_bytes, stat.sha256) == (len(_CONTENT), _DIGEST)
    assert not body.closed
    assert body.tell() == 0


def test_devolve_corpo_no_inicio_quando_o_s3_falha() -> None:
    client = MagicMock()

    def _falhar(**request: Any) -> None:
        request["Body"].read()
        raise ConnectionError("s3=indisponivel")

    client.put_object.side_effect = _falhar
    body = BytesIO(_CONTENT)

    with pytest.raises(ConnectionError):
        S3ObjectStore(client, "bucket").put("raw/objeto", body, _DIGEST)

    assert not body.closed
    assert body.tell() == 0


def test_rejeita_digest_divergente_sem_chamar_o_s3() -> None:
    client = MagicMock()
    body = BytesIO(_CONTENT)

    with pytest.raises(ValueError, match="sha256=mismatch"):
        S3ObjectStore(client, "bucket").put("raw/objeto", body, "0" * 64)

    assert client.method_calls == []
    assert not body.closed
    assert body.tell() == 0


def test_grava_corpo_nao_seekable(s3: Any) -> None:
    stat = S3ObjectStore(s3, "bucket").put("raw/objeto", _SemSeek(_CONTENT), _DIGEST)

    assert (stat.size_bytes, stat.sha256) == (len(_CONTENT), _DIGEST)
    assert _stored(s3, "raw/objeto") == _CONTENT


def test_grava_somente_o_restante_de_corpo_fora_do_inicio(s3: Any) -> None:
    body = BytesIO(b"descartado" + _CONTENT)
    body.seek(len(b"descartado"))

    stat = S3ObjectStore(s3, "bucket").put("raw/objeto", body, _DIGEST)

    assert stat.size_bytes == len(_CONTENT)
    assert _stored(s3, "raw/objeto") == _CONTENT


def test_repete_put_do_mesmo_corpo_e_rejeita_conteudo_divergente(s3: Any) -> None:
    store = S3ObjectStore(s3, "bucket")
    body = BytesIO(_CONTENT)
    first = store.put("raw/objeto", body, _DIGEST)

    assert store.put("raw/objeto", body, _DIGEST) == first

    divergent = BytesIO(b"outro")
    with pytest.raises(Conflict, match="object=immutable"):
        store.put("raw/objeto", divergent, sha256(b"outro").hexdigest())
    assert not divergent.closed
    assert divergent.tell() == 0


@pytest.mark.parametrize(
    "max_size", [16, len(_CONTENT) * 2], ids=["transbordado_em_disco", "em_memoria"]
)
def test_grava_spooled_temporary_file(s3: Any, max_size: int) -> None:
    with SpooledTemporaryFile(max_size=max_size, mode="w+b") as body:
        body.write(_CONTENT)
        body.seek(0)

        stat = S3ObjectStore(s3, "bucket").put("raw/objeto", cast("BinaryIO", body), _DIGEST)

        assert body.tell() == 0
    assert (stat.size_bytes, stat.sha256) == (len(_CONTENT), _DIGEST)
    assert _stored(s3, "raw/objeto") == _CONTENT
