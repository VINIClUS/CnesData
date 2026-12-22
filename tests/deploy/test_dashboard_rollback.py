"""Rollback dos entrypoints do dashboard para as versões vigentes antes da publicação."""

from __future__ import annotations

import json
from typing import TYPE_CHECKING

import pytest

from deploy.dashboard.publish import StaticClients
from deploy.dashboard.publish import main as publish_main
from deploy.dashboard.rollback import RollbackError, load_previous, main, restore_entrypoints
from tests.deploy._static_fakes import (
    BUCKET,
    DISTRIBUTION,
    FakeCloudFront,
    FakeS3,
    dist_tar,
    release_files,
    sha,
)

if TYPE_CHECKING:
    from pathlib import Path

ROOTS = ("theme-init.js", "index.html")


def _published(tmp_path: Path, old: dict[str, bytes] | None) -> tuple[StaticClients, Path]:
    clients = StaticClients(FakeS3(), FakeCloudFront(), BUCKET, DISTRIBUTION)
    assert isinstance(clients.s3, FakeS3)
    base = old or release_files("v0")
    for key, body in sorted((old or {}).items()):
        clients.s3.seed(key, body)
    files = {
        **base,
        "index.html": base["index.html"] + b"-next",
        "theme-init.js": base["theme-init.js"] + b"-next",
    }
    dist = tmp_path / "dist.tar"
    dist.write_bytes(dist_tar(files))
    previous = tmp_path / "previous.json"
    arguments = [
        "--dist-tar",
        str(dist),
        "--bucket",
        BUCKET,
        "--distribution-id",
        DISTRIBUTION,
        "--previous",
        str(previous),
    ]
    assert publish_main(arguments, lambda bucket, distribution: clients) == 0
    return clients, previous


def _s3(clients: StaticClients) -> FakeS3:
    assert isinstance(clients.s3, FakeS3)
    return clients.s3


def test_restaura_theme_e_index_anteriores_e_invalida(tmp_path: Path) -> None:
    old = release_files("v0")
    clients, previous = _published(tmp_path, old)
    invalidations = clients.cloudfront.invalidations
    restored = restore_entrypoints(clients, load_previous(previous.read_bytes(), BUCKET))
    assert [key for key, _ in restored] == list(ROOTS)
    assert {key: _s3(clients).latest(key).body for key in ROOTS} == {key: old[key] for key in ROOTS}
    assert len(invalidations) == 2


def test_entrypoints_ainda_anteriores_nao_geram_copia(tmp_path: Path) -> None:
    old = release_files("v0")
    clients, previous = _published(tmp_path, old)
    targets = load_previous(previous.read_bytes(), BUCKET)
    restore_entrypoints(clients, targets)
    writes = len(_s3(clients).writes())
    record = json.loads(previous.read_text())
    for item in record["entrypoints"]:
        item["version_id"] = _s3(clients).latest(item["key"]).version_id
    previous.write_text(json.dumps(record))
    assert restore_entrypoints(clients, load_previous(previous.read_bytes(), BUCKET)) == ()
    assert len(_s3(clients).writes()) == writes


def test_primeira_publicacao_sem_anterior_e_residual(tmp_path: Path) -> None:
    clients, previous = _published(tmp_path, None)
    with pytest.raises(RollbackError, match="residual"):
        restore_entrypoints(clients, load_previous(previous.read_bytes(), BUCKET))


def test_checksum_divergente_da_versao_anterior_e_recusado(tmp_path: Path) -> None:
    clients, previous = _published(tmp_path, release_files("v0"))
    record = json.loads(previous.read_text())
    record["entrypoints"][0]["sha256"] = sha(b"other")
    previous.write_text(json.dumps(record))
    with pytest.raises(RollbackError, match="checksum"):
        restore_entrypoints(clients, load_previous(previous.read_bytes(), BUCKET))


def test_registro_de_outro_bucket_ou_sem_sha_e_recusado(tmp_path: Path) -> None:
    _, previous = _published(tmp_path, release_files("v0"))
    with pytest.raises(RollbackError, match="bucket"):
        load_previous(previous.read_bytes(), "other-bucket")
    record = json.loads(previous.read_text())
    record["entrypoints"][0]["sha256"] = None
    with pytest.raises(RollbackError, match="unknown_checksum"):
        load_previous(json.dumps(record).encode(), BUCKET)


def test_cli_reporta_residual_com_codigo_de_falha(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    clients, previous = _published(tmp_path, None)
    arguments = ["--previous", str(previous), "--bucket", BUCKET, "--distribution-id", DISTRIBUTION]
    assert main(arguments, lambda bucket, distribution: clients) == 1
    assert "dashboard_rollback=residual" in capsys.readouterr().out
