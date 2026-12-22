"""Publica o dist no bucket do dashboard: assets, readback, entrypoints e invalidação."""

from __future__ import annotations

import argparse
import base64
import binascii
import hashlib
import json
import re
import sys
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any

from cnes_domain.orchestration.static_release import (
    ReleaseObject,
    ReleaseOutcome,
    StaticBucketSnapshot,
    StaticReleaseDecision,
    StoredVersion,
    VersionRef,
    plan_static_release,
)
from deploy.dashboard.candidate import ENTRYPOINTS, INVALIDATION_PATHS, Candidate, read_candidate

if TYPE_CHECKING:
    from collections.abc import Callable, Mapping, Sequence

_MAX_PAGES = 100
_CSS_URL = re.compile(rb"""url\(\s*(["']?)([^"')]+)\1\s*\)""")


class PublicationError(RuntimeError):
    pass


@dataclass(frozen=True)
class StaticClients:
    s3: Any
    cloudfront: Any
    bucket: str
    distribution_id: str


@dataclass(frozen=True)
class Inventory:
    decision: StaticReleaseDecision
    previous: tuple[StoredVersion, ...]


@dataclass(frozen=True)
class Receipt:
    uploaded: tuple[tuple[str, str], ...]
    already_published: tuple[str, ...]
    invalidation_id: str | None


def stored_versions(
    pages: Sequence[Mapping[str, Any]], checksums: Mapping[tuple[str, str], str | None]
) -> tuple[StoredVersion, ...]:
    """Returns:
    Versões com conteúdo; delete marker só define o superseded_at da anterior.
    Raises:
    PublicationError: listagem truncada ou sem versão mais recente única por chave.
    """
    if not pages or pages[-1].get("IsTruncated") is not False:
        raise PublicationError("listing=truncated")
    entries: dict[str, list[tuple[datetime, bool, str, int | None]]] = {}
    for page in pages:
        for item in page.get("Versions", []):
            _listed(entries, item, int(item["Size"]))
        for item in page.get("DeleteMarkers", []):
            _listed(entries, item, None)
    result: list[StoredVersion] = []
    for key, items in entries.items():
        ordered = sorted(items, key=lambda entry: (entry[0], entry[1], entry[2]))
        if not ordered[-1][1] or sum(entry[1] for entry in ordered) != 1:
            raise PublicationError(f"listing=latest key={key}")
        for position, (modified, _, version, size) in enumerate(ordered):
            if size is None:
                continue
            following = ordered[position + 1][0] if position + 1 < len(ordered) else None
            known = hex_checksum(checksums.get((key, version)))
            result.append(StoredVersion(VersionRef(key, version), size, known, modified, following))
    return tuple(sorted(result, key=lambda version: version.ref))


def take_inventory(clients: StaticClients, candidate: Candidate, now: datetime) -> Inventory:
    """Returns:
    Decisão do contrato static_release e os entrypoints vigentes, alvo do rollback.
    Raises:
    PublicationError: listagem truncada ou inconsistente.
    """
    pages = _version_pages(clients)
    checksums = {
        (item["Key"], item["VersionId"]): _head_checksum(clients, item)
        for page in pages
        for item in page.get("Versions", [])
        if item["IsLatest"] is True
    }
    uploads = _incomplete_upload_bytes(clients)
    versions = stored_versions(pages, checksums)
    snapshot = StaticBucketSnapshot(versions, uploads, frozenset(), frozenset(), True)
    decision = plan_static_release(snapshot, candidate.objects, now)
    previous = tuple(
        version
        for version in versions
        if version.superseded_at is None and version.ref.key in ENTRYPOINTS
    )
    return Inventory(decision, previous)


def publish_release(clients: StaticClients, inventory: Inventory, candidate: Candidate) -> Receipt:
    """Returns:
    Versões escritas; assets verificados antes dos entrypoints, index.html por último.
    Raises:
    PublicationError: decisão não PLANNED, readback divergente ou referência CSS ausente.
    """
    decision = inventory.decision
    if decision.outcome is not ReleaseOutcome.PLANNED:
        raise PublicationError(f"static_release={decision.outcome.value}")
    objects = {item.key: item for item in candidate.objects}
    contents = candidate.contents
    assets = [key for key in decision.upload_order if key not in ENTRYPOINTS]
    roots = [key for key in decision.upload_order if key in ENTRYPOINTS]
    uploaded = [(key, _put(clients, objects[key], contents[key])) for key in assets]
    for key, version in uploaded:
        _readback(clients, objects[key], version)
    _verify_css_references(objects, contents)
    for key in roots:
        version = _put(clients, objects[key], contents[key])
        _readback(clients, objects[key], version)
        uploaded.append((key, version))
    invalidation = invalidate(clients, ["publish", *uploaded]) if roots else None
    return Receipt(tuple(uploaded), decision.already_published, invalidation)


def invalidate(clients: StaticClients, reference: Sequence[object]) -> str:
    caller = hashlib.sha256(json.dumps(reference).encode("utf-8")).hexdigest()[:32]
    batch = {
        "Paths": {"Quantity": len(INVALIDATION_PATHS), "Items": list(INVALIDATION_PATHS)},
        "CallerReference": caller,
    }
    result = clients.cloudfront.create_invalidation(
        DistributionId=clients.distribution_id, InvalidationBatch=batch
    )
    return str(result["Invalidation"]["Id"])


def sha256_b64(raw: bytes) -> str:
    return base64.b64encode(hashlib.sha256(raw).digest()).decode("ascii")


def _listed(
    entries: dict[str, list[tuple[datetime, bool, str, int | None]]],
    item: Mapping[str, Any],
    size: int | None,
) -> None:
    modified = item["LastModified"]
    if not isinstance(modified, datetime):
        modified = datetime.fromisoformat(str(modified).replace("Z", "+00:00"))
    if modified.utcoffset() is None:
        raise PublicationError(f"listing=timezone key={item['Key']}")
    record = (modified, item["IsLatest"] is True, str(item["VersionId"]), size)
    entries.setdefault(str(item["Key"]), []).append(record)


def hex_checksum(value: object) -> str | None:
    if not isinstance(value, str) or "-" in value:
        return None
    try:
        raw = base64.b64decode(value, validate=True)
    except binascii.Error:
        return None
    return raw.hex() if len(raw) == 32 else None


def _version_pages(clients: StaticClients) -> list[Mapping[str, Any]]:
    pages: list[Mapping[str, Any]] = []
    marker: dict[str, Any] = {}
    for _ in range(_MAX_PAGES):
        page = clients.s3.list_object_versions(Bucket=clients.bucket, **marker)
        pages.append(page)
        if page.get("IsTruncated") is False:
            return pages
        marker = {
            "KeyMarker": page["NextKeyMarker"],
            "VersionIdMarker": page["NextVersionIdMarker"],
        }
    raise PublicationError("listing=pages")


def _head_checksum(clients: StaticClients, item: Mapping[str, Any]) -> str | None:
    result = clients.s3.head_object(
        Bucket=clients.bucket, Key=item["Key"], VersionId=item["VersionId"], ChecksumMode="ENABLED"
    )
    if result.get("VersionId") != item["VersionId"]:
        raise PublicationError(f"head=version key={item['Key']}")
    return result.get("ChecksumSHA256")


def _incomplete_upload_bytes(clients: StaticClients) -> int:
    listing = clients.s3.list_multipart_uploads(Bucket=clients.bucket)
    if listing.get("IsTruncated") is not False:
        raise PublicationError("multipart=truncated")
    total = 0
    for upload in listing.get("Uploads", []):
        parts = clients.s3.list_parts(
            Bucket=clients.bucket, Key=upload["Key"], UploadId=upload["UploadId"]
        )
        if parts.get("IsTruncated") is not False:
            raise PublicationError(f"parts=truncated key={upload['Key']}")
        total += sum(int(part["Size"]) for part in parts.get("Parts", []))
    return total


def _put(clients: StaticClients, item: ReleaseObject, body: bytes) -> str:
    parameters: dict[str, Any] = {
        "Bucket": clients.bucket,
        "Key": item.key,
        "Body": body,
        "ContentType": item.content_type,
        "CacheControl": item.cache_control,
        "ChecksumSHA256": sha256_b64(body),
    }
    if item.key not in ENTRYPOINTS:
        parameters["IfNoneMatch"] = "*"
    result = clients.s3.put_object(**parameters)
    version = result.get("VersionId")
    if not isinstance(version, str) or not version:
        raise PublicationError(f"put=version key={item.key}")
    if result.get("ChecksumSHA256") != parameters["ChecksumSHA256"]:
        raise PublicationError(f"put=checksum key={item.key}")
    sys.stdout.write(f"dashboard_publish=uploaded key={item.key} version={version}\n")
    return version


def _readback(clients: StaticClients, item: ReleaseObject, version: str) -> None:
    result = clients.s3.get_object(Bucket=clients.bucket, Key=item.key)
    body = result["Body"].read()
    if (
        result.get("VersionId") != version
        or hashlib.sha256(body).hexdigest() != item.sha256
        or len(body) != item.size
        or result.get("ContentType") != item.content_type
        or result.get("CacheControl") != item.cache_control
    ):
        raise PublicationError(f"readback key={item.key}")


def _verify_css_references(
    objects: Mapping[str, ReleaseObject], bodies: Mapping[str, bytes]
) -> None:
    for key, body in bodies.items():
        if not key.endswith(".css"):
            continue
        directory = key.rsplit("/", 1)[0]
        for _, raw in _CSS_URL.findall(body):
            value = raw.decode("utf-8", "replace").split("#", 1)[0].split("?", 1)[0]
            if value.startswith("data:") or not value:
                continue
            relative = f"{directory}/{value.removeprefix('./')}"
            resolved = value[1:] if value.startswith("/") else relative
            if resolved not in objects:
                raise PublicationError(f"reference={resolved} css={key}")


def boto3_clients(bucket: str, distribution_id: str) -> StaticClients:
    import boto3
    from botocore.config import Config

    config = Config(connect_timeout=10, read_timeout=30, retries={"max_attempts": 3})
    return StaticClients(
        boto3.client("s3", config=config),
        boto3.client("cloudfront", config=config),
        bucket,
        distribution_id,
    )


def previous_record(clients: StaticClients, inventory: Inventory) -> bytes:
    entrypoints = [
        {"key": version.ref.key, "version_id": version.ref.version_id, "sha256": version.sha256}
        for version in inventory.previous
    ]
    record = {"bucket": clients.bucket, "entrypoints": entrypoints}
    return (json.dumps(record, indent=2, sort_keys=True) + "\n").encode("utf-8")


def main(
    argv: list[str] | None = None,
    factory: Callable[[str, str], StaticClients] = boto3_clients,
) -> int:
    """Raises:
    PublicationError, CandidateError: dist ou bucket fora do contrato; entrypoints intocados.
    """
    parser = argparse.ArgumentParser(description="Publica o dist do dashboard")
    for name in ("dist-tar", "bucket", "distribution-id", "previous"):
        parser.add_argument(f"--{name}", required=True)
    arguments = parser.parse_args(argv)
    clients = factory(arguments.bucket, arguments.distribution_id)
    candidate = read_candidate(Path(arguments.dist_tar).read_bytes())
    inventory = take_inventory(clients, candidate, datetime.now(UTC))
    Path(arguments.previous).write_bytes(previous_record(clients, inventory))
    receipt = publish_release(clients, inventory, candidate)
    sys.stdout.write(
        f"dashboard_publish=done uploaded={len(receipt.uploaded)} "
        f"already={len(receipt.already_published)} invalidation={receipt.invalidation_id}\n"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
