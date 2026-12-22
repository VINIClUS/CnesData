"""Cache de JWKS por TTL e erro TokenInvalid compartilhados pela verificação OIDC."""

import time
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any, Literal, cast

import httpx

type FetchStage = Literal["discovery", "jwks"]


class TokenInvalid(Exception):
    pass


@dataclass
class _JwksCache:
    fetch: Callable[[str], httpx.Response]
    discovery_url: str
    ttl_seconds: int
    resolve_jwks_uri: Callable[[dict[str, Any]], str]
    error: Callable[[FetchStage, Exception], TokenInvalid]
    _keys: list[dict[str, Any]] = field(
        default_factory=list[dict[str, Any]],
        init=False,
        repr=False,
    )
    _fetched_at: float = field(default=0.0, init=False, repr=False)
    _jwks_uri: str = field(default="", init=False, repr=False)

    def key_for_kid(self, kid: str) -> dict[str, Any]:
        for jwk in self._fresh_keys():
            if jwk.get("kid") == kid:
                return jwk
        self._fetched_at = 0.0
        for jwk in self._fresh_keys():
            if jwk.get("kid") == kid:
                return jwk
        raise TokenInvalid("unknown_kid")

    def _fresh_keys(self) -> list[dict[str, Any]]:
        now = time.time()
        if self._keys and now - self._fetched_at < self.ttl_seconds:
            return self._keys
        url = self._jwks_uri or self._discover()
        try:
            keys = _keys_from(self._document(url))
        except (httpx.HTTPError, ValueError) as e:
            if self._keys:
                return self._keys
            raise self.error("jwks", e) from e
        self._keys = keys
        self._fetched_at = now
        return self._keys

    def _discover(self) -> str:
        try:
            document = self._document(self.discovery_url)
        except (httpx.HTTPError, ValueError) as e:
            raise self.error("discovery", e) from e
        self._jwks_uri = self.resolve_jwks_uri(document)
        return self._jwks_uri

    def _document(self, url: str) -> dict[str, Any]:
        resp = self.fetch(url)
        resp.raise_for_status()
        document = resp.json()
        if not isinstance(document, dict):
            raise ValueError("document_not_object")
        return cast("dict[str, Any]", document)


def _keys_from(document: dict[str, Any]) -> list[dict[str, Any]]:
    keys = document.get("keys", [])
    if not isinstance(keys, list):
        raise ValueError("keys_not_list")
    items = cast("list[object]", keys)
    return [cast("dict[str, Any]", key) for key in items if isinstance(key, dict)]


def discovery_url(issuer: str) -> str:
    """Returns: URL de discovery OIDC do issuer."""
    return f"{issuer.rstrip('/')}/.well-known/openid-configuration"
