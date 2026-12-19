"""Toda operação do OpenAPI do central_api responde sem 5xx e conforme o contrato documentado."""

from __future__ import annotations

import os
from dataclasses import dataclass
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
SERVING_DOCUMENT = "GET /api/v1/dashboard/serving/{dataset_name}/{document_name}"


@dataclass(frozen=True)
class Sample:
    max_examples: int
    deterministic: bool
    seed: int | None = None


def sample() -> Sample:
    """Returns: amostra pequena e determinística; API_FUZZ_MAX_EXAMPLES amplia e aleatoriza,
    com a semente de API_FUZZ_SEED.
    """
    raw = os.environ.get("API_FUZZ_MAX_EXAMPLES")
    if raw is None:
        return Sample(max_examples=SMOKE_MAX_EXAMPLES, deterministic=True)
    seed = os.environ.get("API_FUZZ_SEED")
    return Sample(int(raw), deterministic=False, seed=None if seed is None else int(seed))


@pytest.fixture(scope="module")
def central_api_schema(session_root_ca: tuple[Path, Path]) -> Iterator[BaseSchema]:
    chosen = sample()
    with recorded_api(session_root_ca) as (client, _):
        loaded = schemathesis.openapi.from_asgi("/openapi.json", client.app)
        loaded.config.generation.update(
            max_examples=chosen.max_examples,
            deterministic=chosen.deterministic,
            database="none",
        )
        if chosen.seed is not None:
            loaded.config.seed = chosen.seed
        yield loaded


schema = schemathesis.pytest.from_fixture("central_api_schema")


def test_amostra_padrao_e_pequena_e_deterministica(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("API_FUZZ_MAX_EXAMPLES", raising=False)
    monkeypatch.setenv("API_FUZZ_SEED", "7")

    assert sample() == Sample(max_examples=10, deterministic=True)


def test_nightly_amplia_e_aleatoriza_a_amostra_com_a_semente_do_ambiente(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("API_FUZZ_MAX_EXAMPLES", "500")
    monkeypatch.setenv("API_FUZZ_SEED", "446849841")

    assert sample() == Sample(max_examples=500, deterministic=False, seed=446849841)


def test_serving_rejeita_nome_de_documento_invalido_conforme_o_contrato(
    central_api_schema: BaseSchema,
) -> None:
    operation = central_api_schema.find_operation_by_label(SERVING_DOCUMENT)
    assert operation is not None
    case = operation.Case(path_parameters={"dataset_name": "cnes", "document_name": ":"})

    response = case.call(headers=AUTH)

    assert response.status_code == 422
    case.validate_response(response, checks=CHECKS)


@schema.parametrize()
def test_operacao_responde_sem_5xx_e_conforme_o_openapi(case: Case) -> None:
    case.call_and_validate(headers=AUTH, checks=CHECKS)
