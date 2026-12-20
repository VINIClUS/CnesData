"""Identidade do dispatch e digest do request de start, sem dependência de pydantic."""

from __future__ import annotations

import json
import re
from hashlib import sha256

import icontract

_LOWER_HEX_16 = re.compile(r"^[0-9a-f]{16}$")


def _require_dispatch_id(value: str, name: str) -> str:
    """:raises ValueError: `value` fora de hex16 minúsculo."""
    if not _LOWER_HEX_16.fullmatch(value):
        raise ValueError(f"invalid_{name}")
    return value


def _canonical_hex16(result: str) -> bool:
    return result == f"{int(result, 16):016x}"


# Contracts applied by call, not as decorators: mutmut skips decorated functions.
require_dispatch_id = icontract.ensure(_canonical_hex16)(_require_dispatch_id)


def request_json_sha256(value: object) -> str:
    """Return the canonical digest of a JSON start request."""
    encoded = json.dumps(value, sort_keys=True, separators=(",", ":")).encode()
    return sha256(encoded).hexdigest()
