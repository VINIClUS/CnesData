"""Rollback dos entrypoints do dashboard para as versões vigentes antes da publicação."""

from __future__ import annotations

import argparse
import json
import re
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any

from deploy.dashboard.candidate import ENTRYPOINTS
from deploy.dashboard.publish import StaticClients, boto3_clients, hex_checksum, invalidate

if TYPE_CHECKING:
    from collections.abc import Callable

_SHA256 = re.compile(r"[0-9a-f]{64}")


class RollbackError(RuntimeError):
    pass


@dataclass(frozen=True)
class Previous:
    key: str
    version_id: str
    sha256: str


def load_previous(raw: bytes, bucket: str) -> tuple[Previous, ...]:
    """Raises:
    RollbackError: registro de outro bucket, fora do formato ou sem sha256 conhecido.
    """
    try:
        record: Any = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise RollbackError("previous=json") from error
    if not isinstance(record, dict) or record.get("bucket") != bucket:
        raise RollbackError(f"previous=bucket expected={bucket}")
    result = []
    for item in record.get("entrypoints", []):
        if item.get("key") not in ENTRYPOINTS or not isinstance(item.get("version_id"), str):
            raise RollbackError(f"previous=entry key={item.get('key')}")
        if not isinstance(item.get("sha256"), str) or not _SHA256.fullmatch(item["sha256"]):
            raise RollbackError(f"previous=unknown_checksum key={item['key']}")
        result.append(Previous(item["key"], item["version_id"], item["sha256"]))
    if len({item.key for item in result}) != len(result):
        raise RollbackError("previous=duplicate")
    return tuple(result)


def restore_entrypoints(
    clients: StaticClients, previous: tuple[Previous, ...]
) -> tuple[tuple[str, str], ...]:
    """Returns:
    (chave, versão nova) restauradas; vazio quando os entrypoints já são os anteriores.
    Raises:
    RollbackError: sem par anterior completo (residual) ou cópia com checksum divergente.
    """
    targets = {item.key: item for item in previous}
    changed = [key for key in ENTRYPOINTS if _current(clients, key) != _version(targets, key)]
    if not changed:
        return ()
    if set(targets) != set(ENTRYPOINTS):
        raise RollbackError(f"dashboard_rollback=residual keys={','.join(changed)}")
    restored = tuple((key, _copy(clients, targets[key])) for key in changed)
    invalidate(clients, ["rollback", *restored])
    return restored


def _version(targets: dict[str, Previous], key: str) -> str | None:
    target = targets.get(key)
    return None if target is None else target.version_id


def _current(clients: StaticClients, key: str) -> str | None:
    from botocore.exceptions import ClientError

    try:
        result = clients.s3.head_object(Bucket=clients.bucket, Key=key)
    except ClientError as error:
        if error.response.get("Error", {}).get("Code") in {"404", "NoSuchKey", "NotFound"}:
            return None
        raise
    return result.get("VersionId")


def _copy(clients: StaticClients, target: Previous) -> str:
    source = {"Bucket": clients.bucket, "Key": target.key, "VersionId": target.version_id}
    result = clients.s3.copy_object(
        Bucket=clients.bucket,
        Key=target.key,
        CopySource=source,
        ChecksumAlgorithm="SHA256",
        MetadataDirective="COPY",
    )
    copied = hex_checksum(result.get("CopyObjectResult", {}).get("ChecksumSHA256"))
    if copied != target.sha256:
        raise RollbackError(f"dashboard_rollback=checksum key={target.key}")
    version = result.get("VersionId")
    if not isinstance(version, str) or not version:
        raise RollbackError(f"dashboard_rollback=version key={target.key}")
    sys.stdout.write(f"dashboard_rollback=restored key={target.key} version={version}\n")
    return version


def main(
    argv: list[str] | None = None,
    factory: Callable[[str, str], StaticClients] = boto3_clients,
) -> int:
    """Returns:
    0 com os entrypoints anteriores vigentes; 1 quando o rollback fica residual.
    """
    parser = argparse.ArgumentParser(description="Rollback dos entrypoints do dashboard")
    for name in ("previous", "bucket", "distribution-id"):
        parser.add_argument(f"--{name}", required=True)
    arguments = parser.parse_args(argv)
    clients = factory(arguments.bucket, arguments.distribution_id)
    previous = load_previous(Path(arguments.previous).read_bytes(), arguments.bucket)
    try:
        restored = restore_entrypoints(clients, previous)
    except RollbackError as error:
        sys.stdout.write(f"{error}\n")
        return 1
    sys.stdout.write(f"dashboard_rollback=done restored={len(restored)}\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
