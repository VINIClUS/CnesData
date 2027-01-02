"""Cada chamada AWS das rotas de produção da API tem uma statement da policy planejada."""

import json
from contextlib import suppress
from pathlib import Path

import pytest

from cnes_domain.kernel import TenantId, parse_tenant_id
from cnes_infra.control_plane import tenant_partition
from tests.production.infra._iam_policy_eval import Context, Statement, allowed
from tests.production.infra._step_functions_iam_contracts import Node, resource_at
from tests.production.infra.test_step_functions_iam import ROOT_RUN, NativePlans
from tests.production.infra.test_step_functions_iam_runtime import _runtime_resources, sfn_grants

ROUTE_CALLS = Path(__file__).with_name("_api_route_calls.json")
API_POLICY = "module.runtime_iam.aws_iam_role_policy.api[0]"
NO_PERMISSION = {"sts:GetCallerIdentity"}
HEX, OBJECT = "3335", "354130/sample"

type Row = list[str]


def _rows() -> list[Row]:
    return json.loads(ROUTE_CALLS.read_text(encoding="utf-8"))


def _statements(plan: Node) -> list[Statement]:
    return json.loads(resource_at(plan, API_POLICY)["change"]["after"]["policy"])["Statement"]


def _request(row: Row, resources: Node) -> tuple[str, str, Context]:
    _, action, resource, key = row
    table, data = resources["table"], resources["data"]
    if action.startswith("dynamodb:"):
        arn = table if resource == "table" else f"{table}/{resource}"
        return action, arn, {"dynamodb:LeadingKeys": [key.replace("{hex}", HEX)]}
    if resource == "bucket":
        return action, data, {"s3:prefix": key.replace("{key}", OBJECT)}
    return action, f"{data}/{key.replace('{key}', OBJECT)}", {}


def _data_rows() -> list[Row]:
    return [
        row
        for row in _rows()
        if row[2] in {"table", "bucket", "object"} or row[2].startswith("index/")
    ]


@pytest.fixture
def api_plan(processing_native: NativePlans) -> Node:
    return processing_native.plans[ROOT_RUN]


def test_fixture_cobre_todas_as_rotas_de_agente_e_dashboard() -> None:
    routes = {row[0] for row in _rows()}
    assert {
        "POST /provision/cert",
        "POST /provision/cert/rotate",
        "GET /api/v1/agents/whoami",
        "GET /api/v1/edge/jobs/next",
        "POST /api/v1/edge/jobs/{job_id}/heartbeat",
        "PUT /api/v1/edge/jobs/{job_id}/raw-object",
        "POST /api/v1/edge/raw-manifests",
        "POST /api/v1/public/leads",
        "GET /api/v1/access-requests/mine",
        "POST /api/v1/access-requests",
        "GET /api/v1/dashboard/access-requests",
        "POST /api/v1/dashboard/access-requests/{request_id}/decision",
        "GET /api/v1/dashboard/memberships",
        "GET /api/v1/dashboard/serving/{dataset}/{document}",
        "GET /api/v1/dashboard/competences",
        "GET /api/v1/dashboard/runs",
        "GET /api/v1/dashboard/sources",
        "startup",
    } <= routes
    assert {row[2] for row in _rows()} - {"table", "bucket", "object", "state_machine", "-"} == {
        "index/gsi1",
        "index/gsi3",
    }


@pytest.mark.parametrize("row", _data_rows(), ids=lambda row: " ".join(row))
def test_chamada_de_dados_da_rota_e_permitida_pela_policy_da_api(
    api_plan: Node,
    row: Row,
) -> None:
    action, arn, context = _request(row, _runtime_resources(api_plan))

    assert allowed(_statements(api_plan), action, arn, context), row


def test_chamadas_de_step_functions_estao_nas_statements_condicionais(api_plan: Node) -> None:
    resources = _runtime_resources(api_plan)
    granted = {(action, resource) for action, resource, _ in sfn_grants(resources)}
    calls = {(row[1], resources["machine"]) for row in _rows() if row[2] == "state_machine"}

    assert calls
    assert calls <= granted


def test_chamadas_sem_recurso_dispensam_permissao() -> None:
    assert {row[1] for row in _rows() if row[2] == "-"} <= NO_PERMISSION


def test_toda_statement_de_dados_da_api_serve_alguma_rota(api_plan: Node) -> None:
    resources = _runtime_resources(api_plan)
    requests = [_request(row, resources) for row in _data_rows()]
    unused = [
        statement
        for statement in _statements(api_plan)
        if not any(allowed([statement], *request) for request in requests)
    ]

    assert unused == []


@pytest.mark.parametrize(
    ("action", "resource", "key"),
    [
        ("dynamodb:Query", "table", "TENANT#{hex}"),
        ("dynamodb:GetItem", "table", "TENANT#{hex}"),
        ("dynamodb:PutItem", "table", "TENANT#{hex}"),
        ("dynamodb:ConditionCheckItem", "table", "TENANT#{hex}"),
        ("dynamodb:Query", "index/gsi1", "USER#{hex}"),
    ],
)
def test_policy_da_api_permite_nota_pedido_de_acesso_e_membership(
    api_plan: Node,
    action: str,
    resource: str,
    key: str,
) -> None:
    request = _request(["-", action, resource, key], _runtime_resources(api_plan))

    assert allowed(_statements(api_plan), *request)


@pytest.mark.parametrize(
    ("action", "resource", "key"),
    [
        ("dynamodb:PutItem", "table", "ENV#prod#FENCE"),
        ("dynamodb:UpdateItem", "table", "ENV#prod#ATTEMPTS"),
        ("dynamodb:UpdateItem", "table", "TENANT#{hex}"),
        ("dynamodb:DeleteItem", "table", "TENANT#{hex}#AGENT#{hex}"),
        ("dynamodb:Query", "table", "ENV#prod#FENCE"),
        ("dynamodb:Query", "table", "TENANT#_GLOBAL"),
        ("dynamodb:Query", "index/gsi4", "RUN_RECOVERABLE"),
        ("dynamodb:Query", "index/gsi6", "OUTBOX#PENDING"),
        ("dynamodb:GetItem", "table", "PUBLIC_LEADS"),
        ("dynamodb:Scan", "table", "TENANT#{hex}"),
        ("s3:PutObject", "object", "serving/{key}"),
        ("s3:PutObject", "object", "reconciliation/{key}"),
        ("s3:GetObject", "object", "normalized/{key}"),
        ("s3:ListBucket", "bucket", "tmp/{key}"),
    ],
)
def test_policy_da_api_nega_o_que_nenhuma_rota_usa(
    api_plan: Node,
    action: str,
    resource: str,
    key: str,
) -> None:
    request = _request(["-", action, resource, key], _runtime_resources(api_plan))

    assert not allowed(_statements(api_plan), *request)


def _tenants_by_first_character() -> list[TenantId]:
    tenants = []
    for code in range(256):
        with suppress(ValueError):
            tenants.append(parse_tenant_id(f"{chr(code)}1"))
    return tenants


@pytest.mark.parametrize("suffix", ["", "#AGENT#{hex}", "#RAW#{hex}#{hex}#{hex}", "#RUN#{hex}"])
def test_query_da_api_alcanca_a_particao_de_todo_tenant_valido(
    api_plan: Node,
    suffix: str,
) -> None:
    resources = _runtime_resources(api_plan)
    statements = _statements(api_plan)
    tenants = _tenants_by_first_character()
    rows = [["-", "dynamodb:Query", "table", tenant_partition(item) + suffix] for item in tenants]

    assert {"3", "_", "a", "~"} <= {tenant[0] for tenant in tenants}
    assert [row for row in rows if not allowed(statements, *_request(row, resources))] == []


def test_query_da_api_sem_leading_key_e_negada(api_plan: Node) -> None:
    table = _runtime_resources(api_plan)["table"]

    assert not allowed(_statements(api_plan), "dynamodb:Query", f"{table}/index/gsi1", {})
