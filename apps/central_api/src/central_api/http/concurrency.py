"""Teto de execuções simultâneas para rotas que usam muita memória."""

from __future__ import annotations

import asyncio
import logging
from contextlib import asynccontextmanager
from typing import TYPE_CHECKING

from fastapi import HTTPException

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator

logger = logging.getLogger(__name__)


class ConcurrencyGate:
    def __init__(self, slots: int, wait_seconds: float) -> None:
        self._slots = asyncio.Semaphore(slots)
        self._wait_seconds = wait_seconds

    @asynccontextmanager
    async def slot(self) -> AsyncGenerator[None]:
        """Ocupa uma vaga; a espera não prende thread do servidor.

        Raises: HTTPException: 503 server_busy com Retry-After se nenhuma vaga abrir a tempo.
        """
        try:
            async with asyncio.timeout(self._wait_seconds):
                await self._slots.acquire()
        except TimeoutError:
            logger.warning("concurrency_gate_full wait_seconds=%s", self._wait_seconds)
            raise HTTPException(
                status_code=503, detail="server_busy", headers={"Retry-After": "1"}
            ) from None
        try:
            yield
        finally:
            self._slots.release()
