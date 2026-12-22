"""Chaos injection fixtures for boundary failures."""

from __future__ import annotations

from contextlib import contextmanager
from typing import TYPE_CHECKING, Literal

import pytest

if TYPE_CHECKING:
    from collections.abc import Iterator


@pytest.fixture
def inject_http_failure(monkeypatch):
    @contextmanager
    def injector(mode: Literal["5xx", "timeout", "conn_reset"]) -> Iterator[None]:
        try:
            import httpx
        except ImportError:
            pytest.skip("httpx not installed")

        async def fake_request(self, *args, **kwargs):
            if mode == "5xx":
                return httpx.Response(502, text="upstream down")
            if mode == "timeout":
                raise httpx.TimeoutException("http_timeout")
            raise httpx.ConnectError("conn_reset")

        monkeypatch.setattr(httpx.AsyncClient, "request", fake_request)
        yield

    return injector
