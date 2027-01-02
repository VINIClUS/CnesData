"""Nome e e-mail verificado do usuário pelo userinfo do emissor OIDC."""

import json
import logging
from collections.abc import Callable, Iterable
from concurrent.futures import CancelledError, ThreadPoolExecutor
from dataclasses import dataclass, field
from time import monotonic
from typing import Any, cast
from urllib.parse import urlsplit

import httpx

logger = logging.getLogger(__name__)

_MAX_BYTES = 64 * 1024
_MAX_EMAIL = 254
_MAX_NAME = 200
_WORKERS = 4
_HTTP_OK = 200


@dataclass(frozen=True, slots=True)
class UserIdentity:
    email: str | None = field(default=None, repr=False)
    name: str | None = field(default=None, repr=False)


class _Ignored(Exception):
    pass


class OidcUserInfo:
    def __init__(
        self,
        client: httpx.Client,
        endpoint: Callable[[], str | None],
        allowed_urls: Iterable[str],
        timeout_seconds: float = 3.0,
    ) -> None:
        self._client = client
        self._endpoint = endpoint
        self._origins = frozenset(_origin(url) for url in allowed_urls)
        self._timeout = timeout_seconds
        self._executor = ThreadPoolExecutor(_WORKERS, thread_name_prefix="oidc-userinfo")

    def identity(self, access_token: str, subject: str) -> UserIdentity:
        """Args: access_token: Bearer já verificado; subject: `sub` desse token.
        Returns: Identidade do emissor; vazia em qualquer falha, sem nova tentativa.
        """
        # httpx timeouts are per phase and per address; only the future bounds the caller's wait.
        deadline = monotonic() + self._timeout
        try:
            pending = self._executor.submit(self._fetch, access_token, deadline)
        except RuntimeError:
            return _ignored("shutdown")
        try:
            claims = pending.result(timeout=self._timeout)
            if claims.get("sub") != subject:
                raise _Ignored("subject_mismatch")
        except (CancelledError, RuntimeError):
            return _ignored("shutdown")
        except TimeoutError:
            pending.cancel()
            return _ignored("timeout")
        except (httpx.HTTPError, httpx.InvalidURL, ValueError) as error:
            return _ignored(type(error).__name__)
        except _Ignored as error:
            return _ignored(str(error))
        return _identity(claims)

    def close(self) -> None:
        """Descarta chamadas pendentes sem esperar por elas."""
        self._executor.shutdown(wait=False, cancel_futures=True)

    def _fetch(self, access_token: str, deadline: float) -> dict[str, Any]:
        url = self._endpoint()
        if url is None:
            raise _Ignored("endpoint_missing")
        if not url.startswith("https://") or _origin(url) not in self._origins:
            raise _Ignored("endpoint_not_allowed")
        headers = {"Authorization": f"Bearer {access_token}", "Accept-Encoding": "identity"}
        with self._client.stream(
            "GET", url, headers=headers, timeout=self._timeout, follow_redirects=False
        ) as response:
            if response.status_code != _HTTP_OK:
                raise _Ignored(f"status_{response.status_code}")
            return _claims(_limited_body(response, deadline))


def _ignored(reason: str) -> UserIdentity:
    logger.warning("oidc_userinfo_ignored reason=%s", reason)
    return UserIdentity()


def _origin(url: str) -> str:
    parts = urlsplit(url)
    return f"{parts.scheme}://{parts.netloc}".lower()


def _limited_body(response: httpx.Response, deadline: float) -> bytes:
    body = bytearray()
    for chunk in response.iter_raw():
        body += chunk
        if len(body) > _MAX_BYTES:
            raise _Ignored("too_large")
        if monotonic() > deadline:
            raise _Ignored("timeout")
    return bytes(body)


def _claims(body: bytes) -> dict[str, Any]:
    try:
        document = json.loads(body)
    except (ValueError, RecursionError):
        raise _Ignored("not_json") from None
    if not isinstance(document, dict):
        raise _Ignored("not_object")
    return cast("dict[str, Any]", document)


def _identity(claims: dict[str, Any]) -> UserIdentity:
    # Cognito sends email_verified as the string "true"; the OIDC spec says boolean.
    flag = claims.get("email_verified")
    verified = flag is True or flag == "true"
    return UserIdentity(
        email=_text(claims.get("email"), _MAX_EMAIL) if verified else None,
        name=_text(claims.get("name"), _MAX_NAME),
    )


def _text(value: object, limit: int) -> str | None:
    if not isinstance(value, str) or not value.isprintable():
        return None
    text = value.strip()
    return text if 0 < len(text) <= limit else None
