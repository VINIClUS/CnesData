"""Leitor de publicações sobre parquet real em moto: run vigente, sha256 e cache."""

from collections.abc import Iterator
from dataclasses import replace
from datetime import timedelta
from unittest.mock import Mock

import pytest
from moto import mock_aws

from apps.central_api.tests.dashboard_support import FRAME, NOW, Published, Stack
from apps.central_api.tests.iam_route_trace import TENANT
from central_api.services.published_reader import ImmutableCache, PublishedReader
from central_api.services.serving_access import ServingUnavailable
from cnes_domain.control_plane.enums import RunState

FILE = "cnes.parquet"


@pytest.fixture
def stack(monkeypatch: pytest.MonkeyPatch) -> Iterator[Stack]:
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "testing")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "testing")
    with mock_aws():
        stack = Stack()
        stack.create()
        yield stack


@pytest.fixture
def opened(stack: Stack) -> Mock:
    return Mock(wraps=stack.store)


@pytest.fixture
def reader(stack: Stack, opened: Mock) -> PublishedReader:
    return PublishedReader(stack.control, opened, ImmutableCache())


def _code(action) -> str:
    with pytest.raises(ServingUnavailable) as captured:
        action()
    return captured.value.code


def test_le_so_as_colunas_pedidas_e_reusa_os_bytes_conferidos(stack, reader, opened) -> None:
    stack.publish(Published("run-a"))
    [publication] = reader.current(TENANT, "cnes", "2026-09")

    cbo = reader.read_parquet(publication, FILE, ("cbo",))
    linha = reader.read_parquet(publication, FILE, ("linha", "cnes"))

    assert cbo.equals(FRAME.select("cbo"))
    assert linha.select("linha", "cnes").equals(FRAME.select("linha", "cnes"))
    assert opened.open.call_count == 2
    opened.stat.assert_not_called()


def test_sha_divergente_recusa_e_nao_entra_no_cache(stack, reader, opened) -> None:
    stack.publish(Published("run-a", corrupt=True))
    [publication] = reader.current(TENANT, "cnes", "2026-09")

    for _ in range(2):
        code = _code(lambda: reader.read_parquet(publication, FILE, ("cbo",)))
        assert code == "published_object_mismatch"

    assert opened.open.call_count == 3


def test_empate_de_criacao_decide_pelo_maior_run_id(stack, reader) -> None:
    stack.publish(Published("run-b"))
    stack.publish(Published("run-a"))

    [publication] = reader.current(TENANT, "cnes", "2026-09")
    assert publication.run.run_id == "run-b"


def test_competencia_sem_run_publicado_nao_e_encontrada(stack, reader) -> None:
    stack.run(Published("run-a"), RunState.PROCESSING)
    stack.run(Published("run-b"), RunState.FAILED)

    assert reader.current(TENANT, "cnes", "2026-09") == ()


def test_run_publicado_sem_versao_falha_fechado(stack, reader) -> None:
    stack.run(Published("run-a"), RunState.PUBLISHED)

    assert _code(lambda: reader.current(TENANT, "cnes")) == "active_version_missing"


def test_arquivo_fora_do_manifesto_e_recusado(stack, reader) -> None:
    stack.publish(Published("run-a"))
    [publication] = reader.current(TENANT, "cnes", "2026-09")

    for name in ("sia.parquet", "cnes_local.parquet"):
        code = _code(lambda name=name: reader.read_parquet(publication, name, ("cbo",)))
        assert code == "published_output_missing"


def test_manifesto_de_outra_competencia_ou_ilegivel_e_recusado(stack, reader, opened) -> None:
    stack.publish(Published("run-a"))
    [publication] = reader.current(TENANT, "cnes", "2026-09")
    other = replace(publication, run=publication.run.model_copy(update={"competencia": "2026-08"}))
    broken = PublishedReader(stack.control, opened, Mock(get_or_load=lambda *_: b"{}"))

    assert _code(lambda: reader.manifest(other)) == "manifest_identity_mismatch"
    assert _code(lambda: broken.manifest(publication)) == "run_manifest_invalid"


def test_cache_descarta_o_menos_usado_e_ignora_objeto_maior_que_o_limite() -> None:
    cache = ImmutableCache(capacity_bytes=4)
    loads: list[str] = []

    def read(name: str, body: bytes) -> bytes:
        def load() -> bytes:
            loads.append(name)
            return body

        return cache.get_or_load((TENANT, "run", name), load)

    read("a", b"aa")
    read("b", b"bb")
    read("a", b"aa")
    read("c", b"cc")
    read("a", b"aa")
    read("b", b"bb")
    read("grande", b"12345")
    read("grande", b"12345")

    assert loads == ["a", "b", "c", "b", "grande", "grande"]


def test_cache_separa_o_mesmo_objeto_por_tenant_e_run() -> None:
    cache = ImmutableCache()

    assert cache.get_or_load((TENANT, "run-a", "k"), lambda: b"a") == b"a"
    assert cache.get_or_load((TENANT, "run-b", "k"), lambda: b"b") == b"b"


def test_competencia_antiga_publicada_depois_continua_atras_na_ordem(stack, reader) -> None:
    stack.publish(Published("run-nova", "2026-10"))
    stack.publish(Published("run-antiga", "2026-08", created_at=NOW + timedelta(hours=1)))

    current = reader.current(TENANT, "cnes")

    assert [item.run.competencia for item in current] == ["2026-10", "2026-08"]
    assert reader.current(TENANT, "cnes", "2026-08") == current[1:]
    assert reader.current(TENANT, "sia", "2026-08") == ()
