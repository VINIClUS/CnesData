"""Smoke pós-deploy: health da API, imagem das task definitions e index.html servido."""

from __future__ import annotations

import hashlib
import json
from typing import TYPE_CHECKING, Any

import pytest

from deploy.smoke import SmokeError, check_api, check_index, check_task_images, main
from tests.deploy._static_fakes import dist_tar, release_files

if TYPE_CHECKING:
    from pathlib import Path

ECR = "123456789012.dkr.ecr.us-east-2.amazonaws.com/cnesdata-prod-processor"
IMAGE = f"{ECR}@sha256:{'2' * 64}"
ARNS = {"cnes": "arn:task/cnes:3", "recovery": "arn:task/recovery:3"}


class FakeHttp:
    def __init__(self, responses: dict[str, list[tuple[int, bytes]]]) -> None:
        self.responses = responses
        self.calls: list[str] = []

    def __call__(self, url: str) -> tuple[int, bytes]:
        self.calls.append(url)
        queue = self.responses[url]
        return queue.pop(0) if len(queue) > 1 else queue[0]


def _no_sleep(_: float) -> None:
    return None


def test_api_saudavel_responde_200_nas_duas_rotas() -> None:
    base = "https://api.cnesdata.com.br"
    http = FakeHttp({f"{base}/health/ready": [(503, b""), (200, b"")],
                     f"{base}/api/v1/system/health": [(200, b"{}")]})
    check_api(http, base, _no_sleep)
    assert http.calls == [f"{base}/health/ready", f"{base}/health/ready",
                          f"{base}/api/v1/system/health"]


def test_api_que_nao_responde_200_falha_depois_das_tentativas() -> None:
    base = "https://api.cnesdata.com.br"
    http = FakeHttp({f"{base}/health/ready": [(502, b"")]})
    with pytest.raises(SmokeError, match="health/ready"):
        check_api(http, base, _no_sleep)
    assert len(http.calls) == 5


def test_index_servido_precisa_ter_o_sha_do_dist() -> None:
    body = release_files()["index.html"]
    url = "https://d1.cloudfront.net/index.html"
    http = FakeHttp({url: [(200, b"old"), (200, body)]})
    check_index(http, url, hashlib.sha256(body).hexdigest(), _no_sleep)
    with pytest.raises(SmokeError, match="index_sha256"):
        check_index(FakeHttp({url: [(200, b"old")]}), url, "0" * 64, _no_sleep)


def test_task_definitions_precisam_usar_a_imagem_do_ecr_por_digest() -> None:
    def describe(arn: str) -> dict[str, Any]:
        image = IMAGE if arn.endswith("cnes:3") else IMAGE.replace("2" * 64, "9" * 64)
        return {"taskDefinition": {"containerDefinitions": [{"image": image}]}}

    check_task_images(lambda arn: {"taskDefinition": {"containerDefinitions": [
        {"image": IMAGE}]}}, ARNS, IMAGE)
    with pytest.raises(SmokeError, match="recovery"):
        check_task_images(describe, ARNS, IMAGE)
    with pytest.raises(SmokeError, match="empty"):
        check_task_images(describe, {}, IMAGE)


def test_cli_release_confere_index_do_dist_tar(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    files = release_files()
    dist = tmp_path / "dist.tar"
    dist.write_bytes(dist_tar(files))
    arns = tmp_path / "arns.json"
    arns.write_text(json.dumps(ARNS))
    url = "https://d1.cloudfront.net/index.html"
    monkeypatch.setattr("deploy.smoke.http_get", FakeHttp({url: [(200, files["index.html"])]}))
    monkeypatch.setattr("deploy.smoke.ecs_describe", lambda arn: {
        "taskDefinition": {"containerDefinitions": [{"image": IMAGE}]}})
    arguments = ["release", "--task-arns", str(arns), "--image", IMAGE,
                 "--domain", "d1.cloudfront.net", "--dist-tar", str(dist)]
    assert main(arguments, _no_sleep) == 0
