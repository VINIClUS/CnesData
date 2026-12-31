"""Object store imutável sobre S3."""

from __future__ import annotations

from base64 import b64encode
from dataclasses import dataclass
from datetime import datetime
from tempfile import TemporaryFile
from typing import TYPE_CHECKING, Any, Literal

from botocore.exceptions import ClientError

from cnes_domain.control_plane import Conflict
from cnes_domain.ports import ObjectStat
from cnes_infra.object_store._common import require_digest, stream_with_digest, validate_key

if TYPE_CHECKING:
    from contextlib import AbstractContextManager as ContextManager
    from typing import BinaryIO


def _error_code(error: ClientError) -> str:
    return str(error.response.get("Error", {}).get("Code", ""))


def _is_missing(error: ClientError) -> bool:
    return _error_code(error) in {"404", "NoSuchKey", "NotFound"}


@dataclass(frozen=True, slots=True)
class _StoredObject:
    stat: ObjectStat
    metadata_sha256: str | None
    version_id: str | None


@dataclass(frozen=True, slots=True)
class S3Retention:
    """Configura retenção enviada ao S3."""

    mode: Literal["GOVERNANCE", "COMPLIANCE"]
    retain_until: datetime

    def __post_init__(self) -> None:
        if self.retain_until.utcoffset() is None:
            raise ValueError("retain_until=naive")


@dataclass(frozen=True, slots=True)
class S3PutOptions:
    """Atributos opcionais enviados em cada escrita."""

    retention: S3Retention | None = None
    content_type: str | None = None


class S3ObjectStore:
    def __init__(
        self, client: Any, bucket: str, prefix: str = "", options: S3PutOptions | None = None
    ) -> None:
        put_options = options or S3PutOptions()
        self._client = client
        self._bucket = bucket
        self._prefix = prefix.strip("/")
        self._retention = put_options.retention
        self._content_type = put_options.content_type

    def _key(self, key: str) -> str:
        validate_key(key)
        return f"{self._prefix}/{key}" if self._prefix else key

    def _read_stored(self, key: str) -> _StoredObject | None:
        try:
            response = self._client.get_object(Bucket=self._bucket, Key=self._key(key))
        except ClientError as error:
            if _is_missing(error):
                return None
            raise
        with response["Body"] as body:
            size, digest = stream_with_digest(body)
        stat = ObjectStat(key=key, size_bytes=size, sha256=digest)
        metadata_sha256 = response.get("Metadata", {}).get("sha256")
        return _StoredObject(
            stat=stat,
            metadata_sha256=metadata_sha256,
            version_id=response.get("VersionId"),
        )

    def _read_stat(self, key: str) -> ObjectStat | None:
        stored = self._read_stored(key)
        return None if stored is None else stored.stat

    def _put_request(self, key: str, staged: BinaryIO, expected_sha256: str) -> dict[str, Any]:
        request: dict[str, Any] = {
            "Body": staged,
            "Bucket": self._bucket,
            "IfNoneMatch": "*",
            "Key": self._key(key),
            "Metadata": {"sha256": expected_sha256},
        }
        if self._content_type is not None:
            request["ContentType"] = self._content_type
        if self._retention is not None:
            request.update(
                ChecksumAlgorithm="SHA256",
                ChecksumSHA256=b64encode(bytes.fromhex(expected_sha256)).decode(),
                ObjectLockMode=self._retention.mode,
                ObjectLockRetainUntilDate=self._retention.retain_until,
            )
        return request

    def _validate_response_checksum(self, response: dict[str, Any], expected_sha256: str) -> None:
        if self._retention is None:
            return
        actual = response.get("ChecksumSHA256")
        if actual is None:
            raise ValueError("checksum_response=missing")
        expected = b64encode(bytes.fromhex(expected_sha256)).decode()
        if actual != expected:
            raise ValueError("checksum_response=mismatch")

    def _validate_replay_retention(self, key: str, version_id: str | None) -> None:
        requested = self._retention
        if requested is None:
            return
        if not version_id:
            raise Conflict("retention_version=missing")
        response = self._client.get_object_retention(
            Bucket=self._bucket,
            Key=self._key(key),
            VersionId=version_id,
        )
        existing = response.get("Retention", {})
        retain_until = existing.get("RetainUntilDate")
        sufficient_until = (
            isinstance(retain_until, datetime) and retain_until >= requested.retain_until
        )
        if existing.get("Mode") != requested.mode or not sufficient_until:
            raise Conflict("retention=insufficient")

    def _put_staged(
        self, key: str, staged: BinaryIO, size: int, expected_sha256: str
    ) -> ObjectStat:
        attempt = 0
        while True:  # noqa: PLR1702
            staged.seek(0)
            try:
                response = self._client.put_object(
                    **self._put_request(key, staged, expected_sha256)
                )
            except ClientError as error:
                code = _error_code(error)
                if code == "BadDigest":
                    raise ValueError("checksum=rejected") from error
                if code not in {"ConditionalRequestConflict", "PreconditionFailed"}:
                    raise
                existing = self._read_stored(key)
                if existing is not None:
                    values = (
                        existing.stat.size_bytes,
                        existing.stat.sha256,
                        existing.metadata_sha256,
                    )
                    if values != (size, expected_sha256, expected_sha256):
                        raise Conflict("object=immutable") from error
                    self._validate_replay_retention(key, existing.version_id)
                    return existing.stat
                if code == "PreconditionFailed" or attempt == 2:
                    raise Conflict("conditional_request=conflict") from error
                attempt += 1
                continue
            self._validate_response_checksum(response, expected_sha256)
            return ObjectStat(key=key, size_bytes=size, sha256=expected_sha256)

    def _put_borrowed(self, key: str, body: BinaryIO, expected_sha256: str) -> ObjectStat:
        try:
            size, digest = stream_with_digest(body)
            require_digest(digest, expected_sha256)
            return self._put_staged(key, body, size, digest)
        finally:
            body.seek(0)

    def put(self, key: str, body: BinaryIO, expected_sha256: str) -> ObjectStat:
        validate_key(key)
        if body.seekable() and body.tell() == 0:
            return self._put_borrowed(key, body, expected_sha256)
        with TemporaryFile("w+b") as staged:
            size, digest = stream_with_digest(body, staged)
            require_digest(digest, expected_sha256)
            staged.seek(0)
            return self._put_staged(key, staged, size, digest)

    def open(self, key: str) -> ContextManager[BinaryIO]:
        response = self._client.get_object(Bucket=self._bucket, Key=self._key(key))
        return response["Body"]

    def stat(self, key: str) -> ObjectStat | None:
        validate_key(key)
        return self._read_stat(key)

    def promote(self, source_key: str, destination_key: str, expected_sha256: str) -> ObjectStat:
        validate_key(source_key)
        validate_key(destination_key)
        with self.open(source_key) as source:
            return self.put(destination_key, source, expected_sha256)

    def delete(self, key: str) -> None:
        self._client.delete_object(Bucket=self._bucket, Key=self._key(key))
