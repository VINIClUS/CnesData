"""Smoke pós-deploy: health da API, imagem das task definitions e index.html servido."""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import TYPE_CHECKING, Any

from deploy.dashboard.candidate import read_candidate

if TYPE_CHECKING:
    from collections.abc import Callable, Mapping

    Get = Callable[[str], tuple[int, bytes]]
    Sleep = Callable[[float], None]

API_ROUTES = ("/health/ready", "/api/v1/system/health")
API_ATTEMPTS = 5
INDEX_ATTEMPTS = 20


class SmokeError(RuntimeError):
    pass


def http_get(url: str) -> tuple[int, bytes]:
    request = urllib.request.Request(url, headers={"Cache-Control": "no-cache"})
    try:
        with urllib.request.urlopen(request, timeout=15) as response:
            return response.status, response.read()
    except urllib.error.HTTPError as error:
        return error.code, b""
    except urllib.error.URLError:
        return 0, b""


def ecs_describe(arn: str) -> dict[str, Any]:
    import boto3

    return boto3.client("ecs").describe_task_definition(taskDefinition=arn)


def check_api(get: Get, base: str, sleep: Sleep) -> None:
    """Raises:
    SmokeError: rota que não responde 200 dentro das tentativas.
    """
    for route in API_ROUTES:
        _wait(
            lambda url=f"{base.rstrip('/')}{route}": get(url)[0] == 200,
            (API_ATTEMPTS, 10.0),
            sleep,
            f"smoke=api route={route}",
        )
        sys.stdout.write(f"smoke=ok route={route}\n")


def check_index(get: Get, url: str, expected: str, sleep: Sleep) -> None:
    """Raises:
    SmokeError: index.html servido sem o sha256 do dist dentro das tentativas.
    """

    def served() -> bool:
        status, body = get(url)
        return status == 200 and hashlib.sha256(body).hexdigest() == expected

    _wait(served, (INDEX_ATTEMPTS, 30.0), sleep, f"smoke=index_sha256 url={url}")
    sys.stdout.write(f"smoke=ok index_sha256={expected}\n")


def check_task_images(
    describe: Callable[[str], Mapping[str, Any]], arns: Mapping[str, str], image: str
) -> None:
    """Raises:
    SmokeError: nenhuma task definition ou container fora da imagem esperada.
    """
    if not arns:
        raise SmokeError("smoke=task_definitions empty")
    for mode, arn in sorted(arns.items()):
        containers = describe(arn)["taskDefinition"]["containerDefinitions"]
        images = {container["image"] for container in containers}
        if images != {image}:
            shown = sorted(_without_registry(item) for item in images)
            raise SmokeError(f"smoke=task_image mode={mode} images={shown}")
        sys.stdout.write(f"smoke=ok task_definition={_family_revision(arn)}\n")


# Task definition ARNs and ECR hosts carry the AWS account id, kept out of the job console.
def _family_revision(arn: str) -> str:
    return arn.rsplit("/", 1)[-1]


def _without_registry(image: str) -> str:
    return image.split("/", 1)[-1]


def _wait(probe: Callable[[], bool], budget: tuple[int, float], sleep: Sleep, error: str) -> None:
    attempts, delay = budget
    for attempt in range(attempts):
        if probe():
            return
        if attempt + 1 < attempts:
            sleep(delay)
    raise SmokeError(error)


def main(argv: list[str] | None = None, sleep: Sleep = time.sleep) -> int:
    """Raises:
    SmokeError: qualquer verificação fora do esperado.
    """
    parser = argparse.ArgumentParser(description="Smoke pós-deploy")
    parser.add_argument("command", choices=("api", "release"))
    for name in ("base", "task-arns", "image", "domain", "dist-tar"):
        parser.add_argument(f"--{name}")
    arguments = parser.parse_args(argv)
    if arguments.command == "api":
        check_api(http_get, arguments.base, sleep)
        return 0
    arns = json.loads(Path(arguments.task_arns).read_text(encoding="utf-8"))
    check_task_images(ecs_describe, arns, arguments.image)
    index = read_candidate(Path(arguments.dist_tar).read_bytes()).contents["index.html"]
    url = f"https://{arguments.domain}/index.html"
    check_index(http_get, url, hashlib.sha256(index).hexdigest(), sleep)
    return 0


if __name__ == "__main__":
    sys.exit(main())
