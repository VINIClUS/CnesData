"""Download do ZIP de artefato: atraso de leitura logo após a criação e recusas de segurança."""

from __future__ import annotations

import io
from email.message import Message
from typing import TYPE_CHECKING, Any
from urllib.error import HTTPError

import pytest

from release import build_candidate as candidate

if TYPE_CHECKING:
    from pathlib import Path
    from urllib.request import Request

PAYLOAD = b"PK-zip-do-candidato"
LOCATION = "https://pipelines.actions.githubusercontent.com/artifact.zip"
API_URL = "https://api.github.com/repos/example/CnesData/actions/artifacts/7/zip"


class Boundary:
    def __init__(self, statuses: list[int], location: str = LOCATION) -> None:
        self.statuses = statuses
        self.location = location
        self.requests: list[Request] = []
        self.redirects: list[Any] = []
        self.sleeps: list[float] = []

    def build_opener(self, *handlers: Any) -> Boundary:
        assert any(isinstance(handler, candidate._NoRedirect) for handler in handlers)
        return self

    def open(self, request: Request, timeout: float) -> io.BytesIO:
        self.requests.append(request)
        status = self.statuses.pop(0)
        if status == 200:
            return io.BytesIO(PAYLOAD)
        headers = Message()
        if status == 302:
            headers["Location"] = self.location
        raise HTTPError(request.full_url, status, "status", headers, io.BytesIO(b"{}"))

    def urlopen(self, url: Any, timeout: float) -> io.BytesIO:
        self.redirects.append(url)
        return io.BytesIO(PAYLOAD)


def _baixar(boundary: Boundary, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    monkeypatch.setenv("GH_TOKEN", "token-efemero")
    monkeypatch.setattr(candidate, "build_opener", boundary.build_opener)
    monkeypatch.setattr(candidate, "urlopen", boundary.urlopen)
    monkeypatch.setattr(candidate, "sleep", boundary.sleeps.append)
    target = tmp_path / "artifact.zip"
    candidate.GitHub("example/CnesData").download({"id": 7}, target)
    return target


def test_download_tolera_404_transitorio_logo_apos_a_criacao_do_artefato(tmp_path, monkeypatch):
    boundary = Boundary([404, 404, 302])
    target = _baixar(boundary, tmp_path, monkeypatch)

    assert target.read_bytes() == PAYLOAD
    assert [request.full_url for request in boundary.requests] == [API_URL] * 3
    assert boundary.sleeps == [5, 10]
    assert boundary.redirects == [LOCATION]


def test_download_recusa_404_persistente_ao_atingir_o_teto_fixo_de_espera(tmp_path, monkeypatch):
    boundary = Boundary([404] * 8)
    with pytest.raises(ValueError, match="artifact=download_status status=404"):
        _baixar(boundary, tmp_path, monkeypatch)

    assert boundary.sleeps == [5, 10, 15, 30, 60, 60]
    assert len(boundary.requests) == 7
    assert boundary.redirects == []
    assert not (tmp_path / "artifact.zip").exists()


@pytest.mark.parametrize("status", [401, 403, 410, 500, 503])
def test_download_recusa_sem_retentar_status_diferente_de_404(status, tmp_path, monkeypatch):
    boundary = Boundary([status, 302])
    with pytest.raises(ValueError, match=f"artifact=download_status status={status}"):
        _baixar(boundary, tmp_path, monkeypatch)

    assert len(boundary.requests) == 1
    assert boundary.sleeps == []


def test_download_recusa_redirect_sem_https_mesmo_apos_404(tmp_path, monkeypatch):
    boundary = Boundary([404, 302], "http://pipelines.actions.githubusercontent.com/artifact.zip")
    with pytest.raises(ValueError, match="artifact=redirect_scheme"):
        _baixar(boundary, tmp_path, monkeypatch)

    assert boundary.redirects == []


def test_download_segue_redirect_sem_enviar_o_token(tmp_path, monkeypatch):
    boundary = Boundary([302])
    target = _baixar(boundary, tmp_path, monkeypatch)

    assert target.read_bytes() == PAYLOAD
    assert boundary.requests[0].get_header("Authorization") == "Bearer token-efemero"
    assert boundary.redirects == [LOCATION]


def test_download_aceita_resposta_direta_sem_redirect(tmp_path, monkeypatch):
    boundary = Boundary([200])
    target = _baixar(boundary, tmp_path, monkeypatch)

    assert target.read_bytes() == PAYLOAD
    assert boundary.redirects == []


def test_download_recusa_arquivo_acima_do_limite_mesmo_apos_404(tmp_path, monkeypatch):
    monkeypatch.setattr(candidate, "MAX_ARCHIVE_BYTES", len(PAYLOAD) - 1)
    with pytest.raises(ValueError, match="artifact=download_size"):
        _baixar(Boundary([404, 302]), tmp_path, monkeypatch)
