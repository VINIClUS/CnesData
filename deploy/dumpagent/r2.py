"""Objetos do dumpagent no R2 via aws CLI: preflight, upload imutável e manifesto de canal."""

from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
from pathlib import Path
from typing import TYPE_CHECKING

from deploy.dumpagent.release import PLATFORM, is_newer, object_prefix, resolve_tag, zip_name

if TYPE_CHECKING:
    from collections.abc import Callable

    Run = Callable[[list[str]], subprocess.CompletedProcess[str]]

IMMUTABLE = "public, max-age=31536000, immutable"
CHANNEL_CACHE = "public, max-age=60, must-revalidate"
_NOT_FOUND = re.compile(r"\(404\)|Not Found|NoSuchKey")


class R2Error(RuntimeError):
    pass


def run_aws(command: list[str]) -> subprocess.CompletedProcess[str]:
    return subprocess.run(command, capture_output=True, text=True, check=False)  # noqa: S603


def preflight(run: Run, bucket: str, prefix: str, version: str) -> None:
    """Raises:
    R2Error: manifesto ou zip já publicados, ou erro de leitura que não é 404.
    """
    for key in (f"{prefix}/release.json", f"{prefix}/{PLATFORM}/{zip_name(version)}"):
        result = run(["aws", "s3api", "head-object", "--bucket", bucket, "--key", key])
        if result.returncode == 0:
            raise R2Error(
                f"version_already_published value={version} key={key} action=publish_new_version"
            )
        if _NOT_FOUND.search(result.stderr) is None:
            raise R2Error(f"preflight_head_object_error key={key} status={result.returncode}")


def upload(run: Run, bucket: str, prefix: str, dist: Path) -> None:
    """Raises:
    R2Error: qualquer cópia recusada; os objetos seguintes não são enviados.
    """
    version = prefix.rsplit("/", 1)[1]
    name = zip_name(version)
    objects = (
        (name, f"{PLATFORM}/{name}", "application/zip"),
        (f"{name}.sha256", f"{PLATFORM}/{name}.sha256", "text/plain"),
        ("release.json", "release.json", "application/json"),
    )
    for local, key, content_type in objects:
        _copy(run, [str(dist / local), f"s3://{bucket}/{prefix}/{key}"], IMMUTABLE, content_type)


def promote_channel(run: Run, bucket: str, channel: str, version: str) -> bool:
    """Returns:
    True quando o canal passa a apontar para a versão; False se o atual já é mais novo.
    Raises:
    R2Error: leitura do canal com erro que não é 404, ou cópia recusada.
    """
    read = run(["aws", "s3", "cp", f"s3://{bucket}/dumpagent/{channel}/latest.json", "-"])
    if read.returncode == 0:
        current = json.loads(read.stdout).get("version")
        if isinstance(current, str) and not is_newer(version, current):
            sys.stdout.write(f"promotion_skipped_not_newer current={current} candidate={version}\n")
            return False
    elif _NOT_FOUND.search(read.stderr) is None:
        raise R2Error(f"channel_manifest_read_error channel={channel} status={read.returncode}")
    source = f"s3://{bucket}/{object_prefix(version, None)}/release.json"
    target = f"s3://{bucket}/dumpagent/{channel}/latest.json"
    _copy(
        run, [source, target, "--metadata-directive", "REPLACE"], CHANNEL_CACHE, "application/json"
    )
    return True


def _copy(run: Run, paths: list[str], cache_control: str, content_type: str) -> None:
    command = [
        "aws",
        "s3",
        "cp",
        *paths,
        "--cache-control",
        cache_control,
        "--content-type",
        content_type,
    ]
    result = run(command)
    if result.returncode != 0:
        raise R2Error(f"r2_copy_failed target={paths[1]} status={result.returncode}")
    sys.stdout.write(f"r2=copied target={paths[1]}\n")


def main(argv: list[str] | None = None) -> int:
    """Raises:
    R2Error: preflight, upload ou promoção fora do contrato.
    """
    parser = argparse.ArgumentParser(description="R2 do dumpagent")
    parser.add_argument("command", choices=("preflight", "upload", "promote"))
    parser.add_argument("--bucket", required=True)
    parser.add_argument("--tag", required=True)
    parser.add_argument("--dry-run-build")
    parser.add_argument("--dist")
    arguments = parser.parse_args(argv)
    version, channel = resolve_tag(arguments.tag)
    prefix = object_prefix(version, arguments.dry_run_build)
    if arguments.command == "preflight":
        preflight(run_aws, arguments.bucket, prefix, version)
    elif arguments.command == "upload":
        upload(run_aws, arguments.bucket, prefix, Path(arguments.dist))
    elif arguments.dry_run_build is not None:
        raise R2Error("promote=dry_run")
    else:
        promote_channel(run_aws, arguments.bucket, channel, version)
    return 0


if __name__ == "__main__":
    sys.exit(main())
