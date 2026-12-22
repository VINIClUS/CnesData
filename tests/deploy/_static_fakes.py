"""Fakes de S3 versionado e CloudFront na fronteira dos clientes boto3."""

from __future__ import annotations

import base64
import hashlib
import io
import tarfile
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any

from botocore.exceptions import ClientError

NOW = datetime(2026, 12, 15, 12, 0, tzinfo=UTC)
BUCKET = "cnesdata-prod-static-web"
DISTRIBUTION = "E2EXAMPLE123"
INDEX_JS = "assets/index-AbCd1234.js"
INDEX_CSS = "assets/index-EfGh5678.css"
FONT = "assets/inter-IjKl9012.woff2"
COGNITO_ISSUER = "https://cognito-idp.us-east-2.amazonaws.com/us-east-2_aBcD3fGh1"
COGNITO_CLIENT_ID = "1a2b3c4d5e6f7g8h9i0j1k2l3m"
COGNITO_DOMAIN = "https://cnesdata-prod54qgag.auth.us-east-2.amazoncognito.com"
COMPILED_OIDC = {
    "VITE_OIDC_AUTHORITY": COGNITO_ISSUER,
    "VITE_OIDC_CLIENT_ID": COGNITO_CLIENT_ID,
    "VITE_OIDC_DOMAIN": COGNITO_DOMAIN,
    "VITE_OIDC_REDIRECT_URI": "https://cnesdata.com.br/auth/callback",
}


def checksum(body: bytes) -> str:
    return base64.b64encode(hashlib.sha256(body).digest()).decode()


def sha(body: bytes) -> str:
    return hashlib.sha256(body).hexdigest()


def index_html(*refs: str, theme: str = "/theme-init.js") -> bytes:
    tags = "".join(f'<script type="module" crossorigin src="/{ref}"></script>' for ref in refs)
    return (
        f'<!doctype html><html><head><script src="{theme}"></script>{tags}'
        '</head><body><div id="root"></div></body></html>'
    ).encode()


def release_files(tag: str = "v1") -> dict[str, bytes]:
    return {
        "index.html": index_html(INDEX_JS, INDEX_CSS) + tag.encode(),
        "theme-init.js": f"/*{tag}*/".encode(),
        INDEX_JS: f"console.log('{tag}')".encode(),
        INDEX_CSS: f"@font-face{{src:url(/{FONT})}} .{tag}{{}}".encode(),
        FONT: b"wOF2" + tag.encode(),
    }


def env_literal(values: dict[str, str]) -> bytes:
    """import.meta.env como o vite build --minify false inlina no bundle."""
    entries = "".join(f', "{name}": "{value}"' for name, value in values.items())
    return (
        f'const __vite_import_meta_env__ = {{"BASE_URL": "/"{entries}}};\n'
        "const env = parseEnv(__vite_import_meta_env__);\n"
    ).encode()


def oidc_files(**values: str) -> dict[str, bytes]:
    return {**release_files(), INDEX_JS: env_literal(COMPILED_OIDC | values)}


def dist_tar(files: dict[str, bytes], *, extra: list[tarfile.TarInfo] | None = None) -> bytes:
    raw = io.BytesIO()
    with tarfile.open(fileobj=raw, mode="w", format=tarfile.USTAR_FORMAT) as tar:
        for directory in (".", "./assets"):
            info = tarfile.TarInfo(directory)
            info.type = tarfile.DIRTYPE
            tar.addfile(info)
        for name, body in sorted(files.items()):
            info = tarfile.TarInfo("./" + name)
            info.size = len(body)
            tar.addfile(info, io.BytesIO(body))
        for info in extra or []:
            tar.addfile(info)
    return raw.getvalue()


def _error(code: str, operation: str) -> ClientError:
    return ClientError({"Error": {"Code": code, "Message": code}}, operation)


@dataclass
class Version:
    version_id: str
    body: bytes
    content_type: str
    cache_control: str
    checksum: str | None
    modified: datetime


@dataclass
class FakeS3:
    objects: dict[str, list[Version]] = field(default_factory=dict)
    calls: list[tuple[str, str]] = field(default_factory=list)
    page_size: int = 1000
    uploads: list[dict[str, Any]] = field(default_factory=list)
    fail_put: set[str] = field(default_factory=set)
    corrupt_get: set[str] = field(default_factory=set)
    counter: int = 0

    def seed(self, key: str, body: bytes, *, known: bool = True, age: int = 30) -> str:
        self.counter += 1
        version = Version(
            f"v{self.counter}",
            body,
            "",
            "",
            checksum(body) if known else None,
            NOW - timedelta(days=age),
        )
        self.objects.setdefault(key, []).append(version)
        return version.version_id

    def latest(self, key: str) -> Version:
        return self.objects[key][-1]

    def writes(self) -> list[str]:
        return [key for operation, key in self.calls if operation in {"put", "copy"}]

    def list_object_versions(self, **parameters: Any) -> dict[str, Any]:
        entries = [
            {
                "Key": key,
                "VersionId": item.version_id,
                "IsLatest": index == len(items) - 1,
                "LastModified": item.modified,
                "Size": len(item.body),
            }
            for key, items in sorted(self.objects.items())
            for index, item in enumerate(items)
        ]
        start = int(parameters.get("VersionIdMarker", "0"))
        page = entries[start : start + self.page_size]
        truncated = start + self.page_size < len(entries)
        result: dict[str, Any] = {"Versions": page, "DeleteMarkers": [], "IsTruncated": truncated}
        if truncated:
            result |= {
                "NextKeyMarker": page[-1]["Key"],
                "NextVersionIdMarker": str(start + self.page_size),
            }
        return result

    def head_object(self, **parameters: Any) -> dict[str, Any]:
        key = parameters["Key"]
        if key not in self.objects:
            raise _error("404", "HeadObject")
        version = parameters.get("VersionId")
        item = self.latest(key) if version is None else self._version(key, version)
        return {"VersionId": item.version_id, "ChecksumSHA256": item.checksum}

    def list_multipart_uploads(self, **_: Any) -> dict[str, Any]:
        return {"Uploads": self.uploads, "IsTruncated": False}

    def list_parts(self, **parameters: Any) -> dict[str, Any]:
        return {"Parts": [{"Size": 7}], "IsTruncated": False}

    def put_object(self, **parameters: Any) -> dict[str, Any]:
        key, body = parameters["Key"], parameters["Body"]
        self.calls.append(("put", key))
        if key in self.fail_put:
            raise _error("InternalError", "PutObject")
        if parameters.get("IfNoneMatch") == "*" and self.objects.get(key):
            raise _error("PreconditionFailed", "PutObject")
        if parameters["ChecksumSHA256"] != checksum(body):
            raise _error("BadDigest", "PutObject")
        self.counter += 1
        version = Version(
            f"v{self.counter}",
            body,
            parameters["ContentType"],
            parameters["CacheControl"],
            parameters["ChecksumSHA256"],
            NOW,
        )
        self.objects.setdefault(key, []).append(version)
        return {"VersionId": version.version_id, "ChecksumSHA256": version.checksum}

    def get_object(self, **parameters: Any) -> dict[str, Any]:
        key = parameters["Key"]
        item = self.latest(key)
        body = item.body + b"!" if key in self.corrupt_get else item.body
        return {
            "Body": io.BytesIO(body),
            "VersionId": item.version_id,
            "ContentType": item.content_type,
            "CacheControl": item.cache_control,
        }

    def copy_object(self, **parameters: Any) -> dict[str, Any]:
        key, source = parameters["Key"], parameters["CopySource"]
        self.calls.append(("copy", key))
        item = self._version(source["Key"], source["VersionId"])
        self.counter += 1
        version = Version(
            f"v{self.counter}",
            item.body,
            item.content_type,
            item.cache_control,
            checksum(item.body),
            NOW,
        )
        self.objects.setdefault(key, []).append(version)
        return {
            "VersionId": version.version_id,
            "CopyObjectResult": {"ChecksumSHA256": version.checksum},
        }

    def _version(self, key: str, version_id: str) -> Version:
        return next(item for item in self.objects[key] if item.version_id == version_id)


@dataclass
class FakeCloudFront:
    invalidations: list[dict[str, Any]] = field(default_factory=list)

    def create_invalidation(self, **parameters: Any) -> dict[str, Any]:
        self.invalidations.append(parameters)
        return {"Invalidation": {"Id": f"I{len(self.invalidations)}"}}
