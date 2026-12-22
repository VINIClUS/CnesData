"""Publicação do dist no bucket: assets antes dos entrypoints, readback e invalidação dirigida."""

from __future__ import annotations

import json
from typing import TYPE_CHECKING, Any

import pytest

from cnes_domain.orchestration.static_release import ReleaseOutcome
from deploy.dashboard.candidate import read_candidate
from deploy.dashboard.publish import (
    PublicationError,
    StaticClients,
    main,
    publish_release,
    take_inventory,
)
from tests.deploy._static_fakes import (
    BUCKET,
    DISTRIBUTION,
    FONT,
    INDEX_CSS,
    INDEX_JS,
    NOW,
    FakeCloudFront,
    FakeS3,
    dist_tar,
    release_files,
    sha,
)

if TYPE_CHECKING:
    from pathlib import Path

ROOTS = ("theme-init.js", "index.html")


def _clients() -> StaticClients:
    return StaticClients(FakeS3(), FakeCloudFront(), BUCKET, DISTRIBUTION)


def _s3(clients: StaticClients) -> FakeS3:
    assert isinstance(clients.s3, FakeS3)
    return clients.s3


def _invalidations(clients: StaticClients) -> list[dict[str, Any]]:
    assert isinstance(clients.cloudfront, FakeCloudFront)
    return clients.cloudfront.invalidations


def _seed(clients: StaticClients, files: dict[str, bytes]) -> None:
    for key, body in sorted(files.items()):
        _s3(clients).seed(key, body)


def _publish(clients: StaticClients, files: dict[str, bytes]):
    candidate = read_candidate(dist_tar(files))
    inventory = take_inventory(clients, candidate, NOW)
    return inventory, publish_release(clients, inventory, candidate)


def test_primeira_publicacao_envia_assets_e_depois_theme_e_index() -> None:
    clients = _clients()
    _, receipt = _publish(clients, release_files())
    writes = _s3(clients).writes()
    assert writes[-2:] == ["theme-init.js", "index.html"]
    assert set(writes[:-2]) == {INDEX_JS, INDEX_CSS, FONT}
    assert [key for key, _ in receipt.uploaded] == writes
    paths = _invalidations(clients)[0]["InvalidationBatch"]["Paths"]
    assert paths == {"Quantity": 2, "Items": ["/index.html", "/theme-init.js"]}
    assert receipt.invalidation_id == "I1"


def test_assets_ja_publicados_com_o_mesmo_sha_nao_sao_reenviados() -> None:
    clients = _clients()
    old = release_files("v0")
    _seed(clients, old)
    files = {**old, "index.html": old["index.html"] + b"-next"}
    inventory, receipt = _publish(clients, files)
    assert _s3(clients).writes() == ["index.html"]
    assert set(receipt.already_published) == {INDEX_JS, INDEX_CSS, FONT, "theme-init.js"}
    previous = {version.ref.key: version.sha256 for version in inventory.previous}
    assert previous == {key: sha(old[key]) for key in ROOTS}


def test_asset_existente_com_hash_desconhecido_recusa_sem_escrever() -> None:
    clients = _clients()
    _s3(clients).seed(INDEX_JS, b"published-elsewhere", known=False)
    candidate = read_candidate(dist_tar(release_files()))
    inventory = take_inventory(clients, candidate, NOW)
    assert inventory.decision.outcome is ReleaseOutcome.REJECTED_OVERWRITE
    with pytest.raises(PublicationError, match="REJECTED_OVERWRITE"):
        publish_release(clients, inventory, candidate)
    assert _s3(clients).writes() == []


@pytest.mark.parametrize("fault", ["corrupt_get", "fail_put"])
def test_falha_em_asset_deixa_os_entrypoints_intocados(fault: str) -> None:
    clients = _clients()
    getattr(_s3(clients), fault).add(INDEX_CSS)
    with pytest.raises(Exception):
        _publish(clients, release_files())
    assert not set(_s3(clients).writes()) & set(ROOTS)
    assert _invalidations(clients) == []


def test_css_com_referencia_ausente_recusa_antes_dos_entrypoints() -> None:
    clients = _clients()
    files = {key: body for key, body in release_files().items() if key != FONT}
    with pytest.raises(PublicationError, match="reference"):
        _publish(clients, files)
    assert not set(_s3(clients).writes()) & set(ROOTS)


def test_listagem_paginada_e_seguida_ate_o_fim() -> None:
    clients = _clients()
    old = release_files("v0")
    _seed(clients, old)
    _s3(clients).page_size = 2
    _, receipt = _publish(clients, old)
    assert receipt.uploaded == ()
    assert receipt.invalidation_id is None


def test_upload_multipart_incompleto_conta_na_capacidade() -> None:
    clients = _clients()
    _s3(clients).uploads.append({"Key": "assets/big-AbCd1234.js", "UploadId": "u1"})
    candidate = read_candidate(dist_tar(release_files()))
    inventory = take_inventory(clients, candidate, NOW)
    total = sum(item.size for item in candidate.objects) + 7
    assert inventory.decision.projected_bytes == total


def test_cli_grava_entrypoints_anteriores_antes_de_publicar(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    clients = _clients()
    old = release_files("v0")
    _seed(clients, old)
    dist = tmp_path / "dist.tar"
    dist.write_bytes(dist_tar({**old, "index.html": old["index.html"] + b"-next"}))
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
    assert main(arguments, lambda bucket, distribution: clients) == 0
    record = json.loads(previous.read_text())
    assert record["bucket"] == BUCKET
    assert {item["key"]: item["sha256"] for item in record["entrypoints"]} == {
        key: sha(old[key]) for key in ROOTS
    }
    assert "dashboard_publish=done" in capsys.readouterr().out
