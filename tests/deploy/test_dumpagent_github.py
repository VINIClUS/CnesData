"""GitHub Release do dumpagent pela API REST: draft, assets e undraft."""

from __future__ import annotations

import json
from typing import TYPE_CHECKING, Any

import pytest

from deploy.dumpagent.github import GithubError, main, publish, upload_draft

if TYPE_CHECKING:
    from pathlib import Path

REPOSITORY = "VINIClUS/CnesData"
TAG = "dumpagent-go-v0.1.3-rc.1"
API = f"https://api.github.com/repos/{REPOSITORY}"


class FakeGithub:
    def __init__(self, releases: list[dict[str, Any]] | None = None) -> None:
        self.releases = releases or []
        self.calls: list[tuple[str, str, Any]] = []

    def __call__(
        self, method: str, url: str, body: bytes | None, content_type: str
    ) -> tuple[int, Any]:
        payload: Any = json.loads(body) if content_type == "application/json" and body else body
        self.calls.append((method, url, payload))
        if method == "GET":
            page = int(url.rsplit("page=", 1)[1])
            return 200, self.releases if page == 1 else []
        if method == "POST" and url == f"{API}/releases":
            release = {
                "id": 5,
                "tag_name": TAG,
                "draft": True,
                "assets": [],
                "upload_url": "https://uploads.github.com/repos/x/releases/5/assets{?name}",
            }
            self.releases.append(release)
            return 201, release
        if method == "PATCH":
            return 200, {"id": 5, "draft": payload["draft"]}
        return (204, None) if method == "DELETE" else (201, {"id": 9})


def _dist(tmp_path: Path) -> Path:
    for name in (
        "dumpagent-v0.1.3-rc.1-windows-amd64.zip",
        "dumpagent-v0.1.3-rc.1-windows-amd64.zip.sha256",
        "release.json",
    ):
        (tmp_path / name).write_bytes(b"x")
    return tmp_path


def test_cria_draft_prerelease_com_notas_e_envia_os_tres_assets(tmp_path: Path) -> None:
    github = FakeGithub()
    upload_draft(github, REPOSITORY, TAG, _dist(tmp_path))
    create = next(
        call for call in github.calls if call[0] == "POST" and call[1].endswith("/releases")
    )
    assert create[2] == {
        "tag_name": TAG,
        "name": f"dumpagent {TAG}",
        "draft": True,
        "prerelease": True,
        "generate_release_notes": True,
    }
    uploads = [call[1] for call in github.calls if call[1].startswith("https://uploads.")]
    assert [url.rsplit("name=", 1)[1] for url in uploads] == [
        "dumpagent-v0.1.3-rc.1-windows-amd64.zip",
        "dumpagent-v0.1.3-rc.1-windows-amd64.zip.sha256",
        "release.json",
    ]


def test_draft_existente_e_reusado_e_asset_homonimo_e_substituido(tmp_path: Path) -> None:
    draft = {
        "id": 5,
        "tag_name": TAG,
        "draft": True,
        "upload_url": "https://uploads.github.com/repos/x/releases/5/assets{?name}",
        "assets": [{"id": 77, "name": "release.json"}],
    }
    github = FakeGithub([draft])
    upload_draft(github, REPOSITORY, TAG, _dist(tmp_path))
    methods = [(method, url) for method, url, _ in github.calls]
    assert ("DELETE", f"{API}/releases/assets/77") in methods
    assert not any(method == "POST" and url == f"{API}/releases" for method, url in methods)


def test_release_ja_publicado_nao_recebe_assets(tmp_path: Path) -> None:
    github = FakeGithub([{"id": 5, "tag_name": TAG, "draft": False, "assets": []}])
    with pytest.raises(GithubError, match="release_already_published"):
        upload_draft(github, REPOSITORY, TAG, _dist(tmp_path))
    assert [call[0] for call in github.calls] == ["GET"]


def test_undraft_confere_a_resposta() -> None:
    github = FakeGithub([{"id": 5, "tag_name": TAG, "draft": True, "assets": []}])
    publish(github, REPOSITORY, TAG)
    assert github.calls[-1] == ("PATCH", f"{API}/releases/5", {"draft": False})


def test_undraft_sem_draft_falha() -> None:
    with pytest.raises(GithubError, match="draft_missing"):
        publish(FakeGithub(), REPOSITORY, TAG)


def test_cli_exige_token(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("GITHUB_TOKEN", raising=False)
    with pytest.raises(GithubError, match="token"):
        main(["undraft", "--repository", REPOSITORY, "--tag", TAG])
