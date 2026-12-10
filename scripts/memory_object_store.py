"""Object store imutavel em memoria para runs golden e testes."""

from __future__ import annotations

from contextlib import nullcontext
from hashlib import sha256
from io import BytesIO
from typing import TYPE_CHECKING

from cnes_domain.control_plane.errors import Conflict
from cnes_domain.ports.object_store import ObjectStat
from cnes_infra.object_store._common import require_digest, validate_key

if TYPE_CHECKING:
    from contextlib import AbstractContextManager as ContextManager
    from typing import BinaryIO


def _stat(key: str, body: bytes) -> ObjectStat:
    return ObjectStat(key=key, size_bytes=len(body), sha256=sha256(body).hexdigest())


class InMemoryObjectStore:
    def __init__(self) -> None:
        self.objects: dict[str, bytes] = {}

    def put(self, key: str, body: BinaryIO, expected_sha256: str) -> ObjectStat:
        validate_key(key)
        content = body.read()
        stat = _stat(key, content)
        require_digest(stat.sha256, expected_sha256)
        current = self.objects.get(key)
        if current is not None and current != content:
            raise Conflict("object=immutable")
        self.objects[key] = content
        return stat

    def open(self, key: str) -> ContextManager[BinaryIO]:
        validate_key(key)
        if key not in self.objects:
            raise FileNotFoundError(key)
        return nullcontext(BytesIO(self.objects[key]))

    def stat(self, key: str) -> ObjectStat | None:
        validate_key(key)
        body = self.objects.get(key)
        return None if body is None else _stat(key, body)

    def delete(self, key: str) -> None:
        validate_key(key)
        self.objects.pop(key, None)

    def promote(self, source_key: str, destination_key: str, expected_sha256: str) -> ObjectStat:
        validate_key(source_key)
        validate_key(destination_key)
        source = self.objects.get(source_key)
        if source is None:
            raise FileNotFoundError(source_key)
        return self.put(destination_key, BytesIO(source), expected_sha256)
