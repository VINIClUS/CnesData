"""DeviceCodeStore: in-memory device code store with TTL.

For PROD, swap with Redis-backed implementation. v1 is in-memory; suitable
for single central_api instance during pilot.
"""

from __future__ import annotations

import asyncio
import secrets
import string
import time
from dataclasses import dataclass
from typing import TYPE_CHECKING, Literal

if TYPE_CHECKING:
    from collections.abc import Callable

    from cnes_domain.kernel import TenantId

_USER_CODE_ALPHABET = string.ascii_uppercase + string.digits
_USER_CODE_LEN = 8
ENDED_CODE_RETENTION_SECONDS = 300
ENDED_CODE_LIMIT = 1024

type EndedCode = Literal["expired", "used"]
type RedeemOutcome = Literal["approved", "unknown"] | EndedCode


@dataclass(frozen=True)
class DeviceAuthorization:
    device_code: str
    user_code: str
    expires_at: float


@dataclass(frozen=True)
class DeviceCodeStatus:
    kind: Literal[
        "authorization_pending",
        "authorized",
        "expired_token",
        "denied",
        "slow_down",
    ]
    tenant_id: TenantId | None = None
    interval: int | None = None


@dataclass
class _Entry:
    device_code: str
    user_code: str
    client_id: str
    scope: str
    expires_at: float
    tenant_id: TenantId | None = None
    consumed: bool = False
    last_polled_at: float | None = None
    current_interval: int = 5


@dataclass(frozen=True)
class _EndedMark:
    outcome: EndedCode
    forget_at: float


def _mark_ended(entry: _Entry) -> _EndedMark:
    return _EndedMark(
        outcome="expired" if entry.tenant_id is None else "used",
        forget_at=entry.expires_at + ENDED_CODE_RETENTION_SECONDS,
    )


def _generate_user_code() -> str:
    raw = "".join(secrets.choice(_USER_CODE_ALPHABET) for _ in range(_USER_CODE_LEN))
    return f"{raw[:4]}-{raw[4:]}"


class DeviceCodeStore:
    """In-memory device code store with TTL + single-use semantics."""

    def __init__(self, now: Callable[[], float] | None = None) -> None:
        self._lock = asyncio.Lock()
        self._by_device: dict[str, _Entry] = {}
        self._by_user: dict[str, str] = {}
        self._ended: dict[str, _EndedMark] = {}
        self._now: Callable[[], float] = now or time.monotonic

    async def issue(
        self,
        *,
        client_id: str,
        scope: str,
        ttl_seconds: int = 600,
    ) -> DeviceAuthorization:
        async with self._lock:
            for _ in range(8):
                user_code = _generate_user_code()
                if user_code not in self._by_user:
                    break
            else:
                raise RuntimeError("user_code_collision")
            device_code = secrets.token_urlsafe(32)
            expires_at = self._now() + ttl_seconds
            entry = _Entry(
                device_code=device_code,
                user_code=user_code,
                client_id=client_id,
                scope=scope,
                expires_at=expires_at,
            )
            self._by_device[device_code] = entry
            self._by_user[user_code] = device_code
            return DeviceAuthorization(
                device_code=device_code,
                user_code=user_code,
                expires_at=expires_at,
            )

    async def redeem_user_code(self, user_code: str, *, tenant_id: TenantId) -> RedeemOutcome:
        async with self._lock:
            now = self._now()
            device_code = self._by_user.get(user_code)
            if device_code is None:
                mark = self._ended.get(user_code)
            else:
                entry = self._by_device[device_code]
                if entry.tenant_id is None and entry.expires_at > now:
                    entry.tenant_id = tenant_id
                    return "approved"
                mark = _mark_ended(entry)
            if mark is None or mark.forget_at <= now:
                return "unknown"
            return mark.outcome

    async def poll_device_code(self, device_code: str) -> DeviceCodeStatus:
        async with self._lock:
            entry = self._by_device.get(device_code)
            if entry is None or entry.consumed:
                return DeviceCodeStatus(kind="expired_token")
            if entry.expires_at <= self._now():
                self._evict(entry)
                return DeviceCodeStatus(kind="expired_token")
            now = self._now()
            if (
                entry.last_polled_at is not None
                and now - entry.last_polled_at < entry.current_interval
            ):
                entry.current_interval = min(60, entry.current_interval * 2)
                return DeviceCodeStatus(
                    kind="slow_down",
                    interval=entry.current_interval,
                )
            entry.last_polled_at = now
            if entry.tenant_id is None:
                return DeviceCodeStatus(kind="authorization_pending")
            entry.consumed = True
            self._evict(entry)
            return DeviceCodeStatus(kind="authorized", tenant_id=entry.tenant_id)

    def _evict(self, entry: _Entry) -> None:
        if self._by_user.pop(entry.user_code, None) is None:
            return
        self._ended.pop(entry.user_code, None)
        self._ended[entry.user_code] = _mark_ended(entry)
        if len(self._ended) > ENDED_CODE_LIMIT:
            del self._ended[next(iter(self._ended))]
