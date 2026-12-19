"""Toda operação do OpenAPI do central_api responde sem 5xx e conforme o contrato documentado."""

from __future__ import annotations

import os
from typing import TYPE_CHECKING

import pytest
import schemathesis
from schemathesis.checks import (
    content_type_conformance,
    not_a_server_error,
    response_headers_conformance,
    response_schema_conformance,
)

from apps.central_api.tests.iam_route_trace import TENANT, TOKEN, recorded_api
from apps.central_api.tests.routes.conftest import session_root_ca

if TYPE_CHECKING:
    from collections.abc import Iterator
    from pathlib import Path

    from fastapi.testclient import TestClient
    from schemathesis import Case
    from schemathesis.schemas import BaseSchema

__all__ = ["session_root_ca"]

SMOKE_MAX_EXAMPLES = 10
CHECKS = (
    not_a_server_error,
    response_schema_conformance,
    content_type_conformance,
    response_headers_conformance,
)
AUTH = {"Authorization": f"Bearer {TOKEN}", "X-Tenant-Id": TENANT}


def generation() -> dict[str, int | bool]:
    """Returns: amostra pequena e determinística; API_FUZZ_MAX_EXAMPLES amplia e aleatoriza."""
    raw = os.environ.get("API_FUZZ_MAX_EXAMPLES")
    if raw is None:
        return {"max_examples": SMOKE_MAX_EXAMPLES, "deterministic": True}
    return {"max_examples": int(raw), "deterministic": False}


@pytest.fixture(scope="module")
def central_api(session_root_ca: tuple[Path, Path]) -> Iterator[TestClient]:
    with recorded_api(session_root_ca) as (client, _):
        yield client


@pytest.fixture(scope="module")
def central_api_schema(central_api: TestClient) -> BaseSchema:
    loaded = schemathesis.openapi.from_asgi("/openapi.json", central_api.app)
    options = generation()
    loaded.config.generation.update(
        max_examples=int(options["max_examples"]),
        deterministic=bool(options["deterministic"]),
        database="none",
    )
    return loaded


schema = schemathesis.pytest.from_fixture("central_api_schema")


def test_amostra_padrao_e_pequena_e_deterministica(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("API_FUZZ_MAX_EXAMPLES", raising=False)

    assert generation() == {"max_examples": 10, "deterministic": True}


def test_nightly_amplia_e_aleatoriza_a_amostra(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("API_FUZZ_MAX_EXAMPLES", "500")

    assert generation() == {"max_examples": 500, "deterministic": False}


@schema.parametrize()
def test_operacao_responde_sem_5xx_e_conforme_o_openapi(case: Case) -> None:
    case.call_and_validate(headers=AUTH, checks=CHECKS)
