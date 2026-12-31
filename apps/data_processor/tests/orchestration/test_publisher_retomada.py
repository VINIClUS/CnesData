"""Retomada da publicação depois de expirar tmp/ (S3 e DynamoDB no moto)."""

import hashlib
from io import BytesIO
from typing import Any
from unittest.mock import Mock

import boto3
import pytest
from botocore.exceptions import ClientError

from apps.data_processor.tests.orchestration import test_publisher as base
from cnes_contracts.manifests.outputs import RunManifest
from cnes_infra.object_store.s3 import S3ObjectStore
from data_processor.orchestration.publisher import DatasetPublisher

adapter = base.adapter

_BUCKET = "data"
_RUN_MANIFEST = (
    f"reconciliation/{base._TENANT}/{base._COMPETENCIA}/{base._RUN_ID}/run-manifest.json"
)


class _Cenario:
    def __init__(self, adapter: Any) -> None:
        self.client = boto3.client("s3", region_name="us-east-1")
        self.client.create_bucket(Bucket=_BUCKET)
        self.store = S3ObjectStore(self.client, _BUCKET)
        self.adapter = adapter
        self.run = base._run()
        adapter.put_run(self.run)
        fake = base._FakeObjectStore()
        self.manifest, self.ref = base._seed_manifest(fake, "unit-m", 1)
        for key, data in fake.objects.items():
            self.store.put(key, BytesIO(data), hashlib.sha256(data).hexdigest())
        self.units = (base._materialize_unit((self.ref,)),)
        self.source = next(key for key in fake.objects if key.endswith(".parquet"))

    def publish(self, control_plane: Any = None) -> Any:
        publisher = DatasetPublisher(self.store, control_plane or self.adapter)
        return publisher.publish(base._request(self.run, self.units))

    def parar_antes_do_pointer(self) -> None:
        plane = Mock(wraps=self.adapter)
        plane.publish_dataset.side_effect = RuntimeError("queda")
        with pytest.raises(RuntimeError, match="queda"):
            self.publish(plane)

    def expirar_tmp(self) -> None:
        for item in self.client.list_objects_v2(Bucket=_BUCKET, Prefix="tmp/").get("Contents", []):
            self.store.delete(item.get("Key", ""))

    def gravar(self, key: str, data: bytes) -> None:
        self.client.put_object(Bucket=_BUCKET, Key=key, Body=data)

    def adulterar_run_manifest(self, **mudancas: Any) -> None:
        with self.store.open(_RUN_MANIFEST) as stream:
            recorded = RunManifest.model_validate_json(stream.read())
        adulterado = recorded.model_copy(update=mudancas)
        self.gravar(_RUN_MANIFEST, adulterado.model_dump_json().encode())

    def pointer(self) -> Any:
        return self.adapter.get_dataset_pointer(base._TENANT, "gold")

    def operacoes(self) -> list[tuple[str, str]]:
        calls: list[tuple[str, str]] = []

        def anotar(params: dict[str, Any], model: Any, **_: Any) -> None:
            calls.append((model.name, params.get("Key", "")))

        self.client.meta.events.register("provide-client-params.s3", anotar)
        return calls

    def negar_leitura(self, key: str) -> None:
        def negar(params: dict[str, Any], **_: Any) -> None:
            if params["Key"] == key:
                raise ClientError({"Error": {"Code": "AccessDenied"}}, "GetObject")

        self.client.meta.events.register("provide-client-params.s3.GetObject", negar)


@pytest.fixture
def cenario(adapter: Any) -> _Cenario:
    return _Cenario(adapter)


def test_retoma_publicacao_com_tmp_inteiro_apagado(cenario: _Cenario) -> None:
    cenario.parar_antes_do_pointer()
    cenario.expirar_tmp()

    result = cenario.publish()

    assert result.run_manifest.outputs == (cenario.manifest,)
    assert cenario.pointer().version_id == base._RUN_ID


def test_retoma_com_origem_apagada_e_sidecar_presente(cenario: _Cenario) -> None:
    cenario.parar_antes_do_pointer()
    cenario.store.delete(cenario.source)

    cenario.publish()

    assert cenario.pointer().version_id == base._RUN_ID


def test_retomada_recusa_destino_com_hash_divergente(cenario: _Cenario) -> None:
    cenario.parar_antes_do_pointer()
    cenario.expirar_tmp()
    cenario.gravar(cenario.manifest.object_key, b"outro")

    with pytest.raises(ValueError, match="promoted_object_hash_mismatch"):
        cenario.publish()

    assert cenario.pointer() is None


def test_retomada_recusa_destino_ausente(cenario: _Cenario) -> None:
    cenario.parar_antes_do_pointer()
    cenario.expirar_tmp()
    cenario.store.delete(cenario.manifest.object_key)

    with pytest.raises(ClientError, match="NoSuchKey"):
        cenario.publish()

    assert cenario.pointer() is None


@pytest.mark.parametrize(
    "mudancas",
    [{"tenant_id": "355030"}, {"run_id": "outra"}, {"dataset_name": "outro"}],
    ids=["tenant", "run", "dataset"],
)
def test_retomada_recusa_run_manifest_de_outra_identidade(
    cenario: _Cenario, mudancas: dict[str, str]
) -> None:
    cenario.parar_antes_do_pointer()
    cenario.expirar_tmp()
    saida = {name: value for name, value in mudancas.items() if name != "dataset_name"}
    chave = cenario.manifest.object_key
    for campo, atual in (("tenant_id", base._TENANT), ("run_id", base._RUN_ID)):
        chave = chave.replace(atual, mudancas.get(campo, atual))
    outputs = (cenario.manifest.model_copy(update={**saida, "object_key": chave}),)
    cenario.adulterar_run_manifest(outputs=outputs, **mudancas)

    with pytest.raises(ValueError, match="run_manifest_identity_mismatch"):
        cenario.publish()

    assert cenario.pointer() is None


@pytest.mark.parametrize(
    "mudancas",
    [{"manifest_id": "outro"}, {"unit_id": "outra"}, {"attempt": 2}],
    ids=["manifest", "unit", "attempt"],
)
def test_retomada_recusa_run_manifest_sem_a_saida_exata(
    cenario: _Cenario, mudancas: dict[str, Any]
) -> None:
    cenario.parar_antes_do_pointer()
    cenario.expirar_tmp()
    cenario.adulterar_run_manifest(outputs=(cenario.manifest.model_copy(update=mudancas),))

    with pytest.raises(ValueError, match="run_manifest_output_missing"):
        cenario.publish()

    assert cenario.pointer() is None


def test_sem_run_manifest_mantem_o_erro_de_sidecar_ausente(cenario: _Cenario) -> None:
    cenario.expirar_tmp()

    with pytest.raises(ClientError, match="NoSuchKey"):
        cenario.publish()


@pytest.mark.parametrize("alvo", ["sidecar", "source"])
def test_acesso_negado_nao_aciona_o_fallback(cenario: _Cenario, alvo: str) -> None:
    cenario.parar_antes_do_pointer()
    cenario.negar_leitura(cenario.ref.manifest_key if alvo == "sidecar" else cenario.source)

    with pytest.raises(ClientError, match="AccessDenied"):
        cenario.publish()

    assert cenario.pointer() is None


def test_caminho_normal_mantem_as_chamadas_ao_s3(cenario: _Cenario) -> None:
    calls = cenario.operacoes()

    cenario.publish()

    destino = cenario.manifest.object_key
    assert calls == [
        ("GetObject", cenario.ref.manifest_key),
        ("GetObject", cenario.source),
        ("PutObject", destino),
        ("GetObject", destino),
        ("GetObject", _RUN_MANIFEST),
        ("PutObject", _RUN_MANIFEST),
    ]
