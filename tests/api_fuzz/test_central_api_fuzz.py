"""Toda operação do OpenAPI do central_api responde sem 5xx e conforme o contrato documentado."""

from __future__ import annotations

import os
from dataclasses import dataclass, replace
from typing import TYPE_CHECKING, Any

import pytest
import schemathesis
from schemathesis.checks import (
    content_type_conformance,
    negative_data_rejection,
    not_a_server_error,
    positive_data_acceptance,
    response_headers_conformance,
    response_schema_conformance,
    status_code_conformance,
)
from schemathesis.generation.feedback import FeedbackSources
from schemathesis.pytest._test_builder import build_operation_test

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
    status_code_conformance,
    negative_data_rejection,
    positive_data_acceptance,
)
AUTH = {"Authorization": f"Bearer {TOKEN}", "X-Tenant-Id": TENANT}
SERVING_DOCUMENT = "GET /api/v1/dashboard/serving/{dataset_name}/{document_name}"
PUBLIC_LEADS = "POST /api/v1/public/leads"
LEGITIMATE = {
    ("POST /oauth/token", 400): positive_data_acceptance,
    ("POST /api/v1/activate/confirm", 400): positive_data_acceptance,
    ("GET /api/v1/billing/status", 200): negative_data_rejection,
}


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


def load_schema(app: Any, chosen: Sample) -> BaseSchema:
    """Args: app ASGI do central_api e amostra.
    Returns: schema do OpenAPI com o tamanho, o modo e a semente da amostra.
    """
    loaded = schemathesis.openapi.from_asgi("/openapi.json", app)
    loaded.config.generation.update(
        max_examples=chosen.max_examples,
        deterministic=chosen.deterministic,
        database="none",
    )
    if chosen.seed is not None:
        loaded.config.seed = chosen.seed
    return loaded


@pytest.fixture(scope="module")
def central_api_schema(session_root_ca: tuple[Path, Path]) -> Iterator[BaseSchema]:
    chosen = sample()
    with recorded_api(session_root_ca) as (client, _):
        yield load_schema(client.app, chosen)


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


def _casos_gerados(app: Any, chosen: Sample) -> list[str]:
    operation = load_schema(app, chosen).find_operation_by_label(PUBLIC_LEADS)
    assert operation is not None
    seen: list[str] = []

    def record(case: Case) -> None:
        seen.append(repr((case.path_parameters, case.query, case.headers, case.body)))

    # Same builder the schemathesis pytest plugin uses, so config.seed precedence is exercised.
    build_operation_test(
        config=operation.schema.config,
        operation=operation,
        test_func=record,
        given_kwargs={},
        feedback=FeedbackSources(),
    )()
    return seen


def test_mesma_semente_gera_os_mesmos_casos_e_outra_semente_muda(
    central_api_schema: BaseSchema, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("API_FUZZ_MAX_EXAMPLES", "5")
    monkeypatch.setenv("API_FUZZ_SEED", "1234")
    chosen = sample()

    primeira = _casos_gerados(central_api_schema.app, chosen)

    assert primeira == _casos_gerados(central_api_schema.app, chosen)
    assert primeira != _casos_gerados(central_api_schema.app, replace(chosen, seed=4321))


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
    response = case.call(headers=AUTH)

    excluded = LEGITIMATE.get((case.operation.label, response.status_code))
    case.validate_response(
        response,
        checks=CHECKS,
        excluded_checks=[excluded] if excluded else None,
        transport_kwargs={"headers": AUTH},
    )
