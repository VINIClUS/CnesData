"""Leitura do dist.tar do build como candidato do contrato static_release, sem I/O de nuvem."""

from __future__ import annotations

import io
import re
import tarfile
from dataclasses import dataclass
from typing import TYPE_CHECKING

from cnes_domain.orchestration.static_release import ReleaseObject, describe_release_object

if TYPE_CHECKING:
    from collections.abc import Mapping

ENTRYPOINTS = ("theme-init.js", "index.html")
INVALIDATION_PATHS = ("/index.html", "/theme-init.js")
_TAR_LIMIT = 64 * 1024**2
_TAG = re.compile(rb"<(?:script|link)\b[^>]*>", re.IGNORECASE)
_ATTRIBUTE = re.compile(rb"""\b(?:src|href)\s*=\s*(["']?)([^"'\s>]*)""", re.IGNORECASE)


class CandidateError(ValueError):
    pass


@dataclass(frozen=True)
class Candidate:
    objects: tuple[ReleaseObject, ...]
    contents: Mapping[str, bytes]


def read_candidate(dist_tar: bytes) -> Candidate:
    """Returns:
    Objetos descritos pelo contrato e seus bytes, a partir do dist.tar do build.
    Raises:
    CandidateError: membro não regular, chave fora do contrato ou referência relativa.
    """
    if len(dist_tar) > _TAR_LIMIT:
        raise CandidateError("dist=size")
    contents: dict[str, bytes] = {}
    objects: list[ReleaseObject] = []
    with tarfile.open(fileobj=io.BytesIO(dist_tar), mode="r:") as archive:
        objects.extend(
            _member(archive, member, contents) for member in archive if not member.isdir()
        )
    if "index.html" in contents:
        _reject_relative_references(contents["index.html"])
    return Candidate(tuple(sorted(objects, key=lambda item: item.key)), contents)


def _member(
    archive: tarfile.TarFile, member: tarfile.TarInfo, contents: dict[str, bytes]
) -> ReleaseObject:
    if not member.isreg():
        raise CandidateError(f"member={member.name}")
    key = member.name.removeprefix("./")
    if key in contents or key.startswith("/") or ".." in key.split("/"):
        raise CandidateError(f"key={key}")
    stream = archive.extractfile(member)
    if stream is None:
        raise CandidateError(f"member={member.name}")
    body = stream.read(member.size + 1)
    item = describe_release_object(key, body)
    if item is None or len(body) != member.size:
        raise CandidateError(f"key={key}")
    contents[key] = body
    return item


def _reject_relative_references(index: bytes) -> None:
    for tag in _TAG.findall(index):
        for quote, value in _ATTRIBUTE.findall(tag):
            if not quote or not value.startswith(b"/") or value.startswith(b"//"):
                raise CandidateError("relative_reference")
