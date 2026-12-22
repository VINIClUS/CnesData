"""Leitura do dist.tar como candidato do contrato static_release."""

from __future__ import annotations

import tarfile

import pytest

from deploy.dashboard.candidate import CandidateError, read_candidate
from tests.deploy._static_fakes import INDEX_JS, dist_tar, index_html, release_files, sha


def test_dist_tar_vira_objetos_ordenados_com_sha_e_cabecalhos() -> None:
    files = release_files()
    candidate = read_candidate(dist_tar(files))
    assert [item.key for item in candidate.objects] == sorted(files)
    index = next(item for item in candidate.objects if item.key == "index.html")
    assert index.sha256 == sha(files["index.html"])
    assert index.cache_control == "no-cache"
    asset = next(item for item in candidate.objects if item.key == INDEX_JS)
    assert asset.cache_control == "public,max-age=31536000,immutable"
    assert candidate.contents == files


def _link(name: str) -> tarfile.TarInfo:
    info = tarfile.TarInfo(name)
    info.type = tarfile.SYMTYPE
    info.linkname = "/etc/passwd"
    return info


@pytest.mark.parametrize(
    ("files", "extra", "reason"),
    [
        (release_files(), [_link("./assets/x-AbCd1234.js")], "member"),
        ({**release_files(), "../escape.js": b"x"}, [], "key"),
        ({**release_files(), "robots.txt": b"x"}, [], "key"),
        (
            {
                **release_files(),
                "index.html": index_html("assets/index-AbCd1234.js", theme="theme-init.js"),
            },
            [],
            "relative",
        ),
    ],
    ids=["link", "traversal", "fora-do-contrato", "referencia-relativa"],
)
def test_dist_fora_do_contrato_e_recusado(
    files: dict[str, bytes], extra: list[tarfile.TarInfo], reason: str
) -> None:
    with pytest.raises(CandidateError, match=reason):
        read_candidate(dist_tar(files, extra=extra))
