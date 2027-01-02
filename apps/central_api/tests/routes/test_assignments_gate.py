"""Vagas das rotas de vínculos: espera, recusa e devolução."""

import asyncio
from typing import Any
from unittest.mock import Mock

import httpx
import pytest
from fastapi import FastAPI

from central_api.http import ConcurrencyGate
from central_api.routes import assignments
from central_api.routes.dashboard_reads import get_dashboard_reads
from central_api.routes.serving import ServingPrincipal, get_serving_principal
from cnes_domain.kernel.types import TenantId

URL = "/api/v1/dashboard/overview?competencia=2026-09"


@pytest.fixture
def app() -> FastAPI:
    app = FastAPI()
    app.include_router(assignments.router)
    app.state.assignments_gate = ConcurrencyGate(1, 0.05)
    principal = ServingPrincipal(TenantId("354130"), "user-1")
    app.dependency_overrides[get_serving_principal] = lambda: principal
    app.dependency_overrides[get_dashboard_reads] = lambda: Mock(
        assignments=Mock(return_value=None)
    )
    return app


def _client(app: FastAPI) -> httpx.AsyncClient:
    return httpx.AsyncClient(transport=httpx.ASGITransport(app), base_url="http://api")


def test_sem_vaga_responde_503_com_retry_after_e_a_vaga_volta(app: FastAPI) -> None:
    async def scenario() -> tuple[httpx.Response, list[int]]:
        gate: ConcurrencyGate = app.state.assignments_gate
        async with _client(app) as client:
            async with gate.slot():
                busy = await client.get(URL)
            invalid = await client.get(URL.replace("2026-09", "x"))
            return busy, [invalid.status_code, (await client.get(URL)).status_code]

    busy, after = asyncio.run(scenario())

    assert (busy.status_code, busy.json()) == (503, {"detail": "server_busy"})
    assert busy.headers["retry-after"] == "1"
    assert after == [422, 404]


def test_quem_espera_entra_quando_a_vaga_abre(app: FastAPI) -> None:
    app.state.assignments_gate = gate = ConcurrencyGate(1, 10)

    async def scenario() -> int:
        async with _client(app) as client:
            async with gate.slot():
                waiting = asyncio.create_task(client.get(URL))
                while not gate._slots._waiters:
                    await asyncio.sleep(0)
            return (await waiting).status_code

    assert asyncio.run(scenario()) == 404


def test_desconexao_durante_o_corpo_nao_vira_erro_interno(app: FastAPI) -> None:
    sent: list[Any] = []

    async def receive() -> Any:
        return {"type": "http.disconnect"}

    async def send(message: Any) -> None:
        sent.append(message)

    path = "/api/v1/dashboard/assignments/search"
    scope = {"type": "http", "method": "POST", "path": path, "headers": [], "query_string": b""}

    asyncio.run(app(scope, receive, send))

    assert sent[0]["status"] == 400
