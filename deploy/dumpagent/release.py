"""Tag, canal, prefixo de objetos e manifesto de update do dumpagent."""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import sys
import zipfile
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from deploy.schema import validate

ROOT = Path(__file__).resolve().parents[2]
SCHEMA_PATH = ROOT / "docs/contracts/dumpagent-update-manifest.schema.json"
PLATFORM = "windows-amd64"
_TAG = re.compile(r"dumpagent-go-(v(\d+)\.(\d+)\.(\d+)(?:-(rc|beta|alpha)\.(\d+))?)")


class DumpagentError(ValueError):
    pass


@dataclass(frozen=True)
class ManifestInput:
    version: str
    channel: str
    tag: str
    zip_path: Path
    base_url: str
    repository_url: str
    prefix: str
    min_supported: str


def resolve_tag(tag: str) -> tuple[str, str]:
    """Returns:
    (versão, canal): stable sem sufixo, rc para rc/beta/alpha.
    Raises:
    DumpagentError: tag fora de dumpagent-go-v<semver>.
    """
    found = _TAG.fullmatch(tag)
    if found is None:
        raise DumpagentError(f"version_invalid value={tag!r}")
    return found.group(1), "rc" if found.group(5) else "stable"


def is_newer(candidate: str, current: str) -> bool:
    return _precedence(candidate) > _precedence(current)


def object_prefix(version: str, dry_run_build: str | None) -> str:
    if dry_run_build is None:
        return f"dumpagent/{version}"
    return f"dumpagent/_dryrun/{dry_run_build}/{version}"


def zip_name(version: str) -> str:
    return f"dumpagent-{version}-{PLATFORM}.zip"


def check_zip(path: Path) -> None:
    """Raises:
    DumpagentError: zip com qualquer membro além de dumpagent.exe na raiz.
    """
    with zipfile.ZipFile(path) as archive:
        names = archive.namelist()
    if names != ["dumpagent.exe"]:
        raise DumpagentError(f"zip_content_invalid members={names}")


def build_manifest(source: ManifestInput, now: datetime) -> dict[str, Any]:
    """Raises:
    DumpagentError: base URL ausente.
    ValidationError: manifesto fora de docs/contracts/dumpagent-update-manifest.schema.json.
    """
    if not source.base_url.strip():
        raise DumpagentError("releases_public_base_url_unset")
    name = zip_name(source.version)
    body = source.zip_path.read_bytes()
    repository = source.repository_url.rstrip("/")
    manifest = {
        "schema_version": 1,
        "channel": source.channel,
        "version": source.version,
        "released_at": f"{now.astimezone(UTC):%Y-%m-%dT%H:%M:%SZ}",
        "min_supported_version": source.min_supported,
        "release_notes_url": f"{repository}/releases/tag/{source.tag}",
        "artifacts": {
            PLATFORM: {
                "url": f"{source.base_url.rstrip('/')}/{source.prefix}/{PLATFORM}/{name}",
                "fallback_url": f"{repository}/releases/download/{source.tag}/{name}",
                "sha256": hashlib.sha256(body).hexdigest(),
                "size": len(body),
            }
        },
    }
    validate(json.loads(SCHEMA_PATH.read_text(encoding="utf-8")), manifest)
    return manifest


def _precedence(version: str) -> tuple[int, int, int, int, str, int]:
    found = _TAG.fullmatch(f"dumpagent-go-{version}")
    if found is None:
        raise DumpagentError(f"version_invalid value={version!r}")
    major, minor, patch = (int(found.group(index)) for index in (2, 3, 4))
    if found.group(5) is None:
        return major, minor, patch, 1, "", 0
    return major, minor, patch, 0, found.group(5), int(found.group(6))


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Release do dumpagent")
    commands = parser.add_subparsers(dest="command", required=True)
    resolve = commands.add_parser("resolve")
    resolve.add_argument("--tag", required=True)
    resolve.add_argument("--field", choices=("version", "channel", "zip"), required=True)
    resolve.add_argument("--dry-run-build")
    manifest = commands.add_parser("manifest")
    for name in ("tag", "zip", "base-url", "repository-url", "min-supported-file", "out"):
        manifest.add_argument(f"--{name}", required=True)
    manifest.add_argument("--dry-run-build")
    commands.add_parser("prefix").add_argument("--tag", required=True)
    commands.add_parser("check-zip").add_argument("--zip", required=True)
    newer = commands.add_parser("newer")
    newer.add_argument("--candidate", required=True)
    newer.add_argument("--current", required=True)
    return parser


def _manifest(arguments: argparse.Namespace) -> None:
    version, channel = resolve_tag(arguments.tag)
    archive = Path(arguments.zip)
    check_zip(archive)
    source = ManifestInput(
        version=version,
        channel=channel,
        tag=arguments.tag,
        zip_path=archive,
        base_url=arguments.base_url,
        repository_url=arguments.repository_url,
        prefix=object_prefix(version, arguments.dry_run_build),
        min_supported=Path(arguments.min_supported_file).read_text(encoding="utf-8").strip(),
    )
    manifest = build_manifest(source, datetime.now(UTC))
    Path(arguments.out).write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")


def main(argv: list[str] | None = None) -> int:
    """Returns:
    0; em `newer`, 1 quando o candidato não é mais novo que o atual.
    Raises:
    DumpagentError, ValidationError: tag, zip ou manifesto fora do contrato.
    """
    arguments = _parser().parse_args(argv)
    if arguments.command == "manifest":
        _manifest(arguments)
        return 0
    if arguments.command == "check-zip":
        check_zip(Path(arguments.zip))
        return 0
    if arguments.command == "newer":
        return 0 if is_newer(arguments.candidate, arguments.current) else 1
    version, channel = resolve_tag(arguments.tag)
    if arguments.command == "prefix":
        sys.stdout.write(object_prefix(version, None) + "\n")
        return 0
    values = {"version": version, "channel": channel, "zip": zip_name(version)}
    sys.stdout.write(values[arguments.field] + "\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
