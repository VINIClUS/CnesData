import json
import re
import shutil
import subprocess
from pathlib import Path
from typing import Any

import pytest

from tests.production.infra._iam_policy_eval import allowed
from tests.production.infra._prod_inputs_native import (
    ACCOUNT,
    PRODUCTION_RUN,
    NativePlan,
    fixture_identities,  # noqa: F401
    fixture_production_plan,  # noqa: F401
)
from tests.production.infra.conftest import TofuContext

type Node = dict[str, Any]

REPO_ROOT = Path(__file__).resolve().parents[3]
DEPLOYER_ROOT = REPO_ROOT / "infra/opentofu/env/deployer"
TFVARS = "deployer.tfvars.example.json"
RUN = "deployer"
IAM = f"arn:aws:iam::{ACCOUNT}"
ROLE_NAME = "cnesdata-prod-promotion"
ROLE_ARN = f"{IAM}:role/{ROLE_NAME}"
BOUNDARY_ARN = f"{IAM}:policy/cnesdata-prod-workload-boundary"
TRUST_ANCHOR = (
    f"arn:aws:rolesanywhere:us-east-2:{ACCOUNT}:trust-anchor/00000000-0000-4000-8000-000000000005"
)
STATE_BUCKET = f"arn:aws:s3:::personal-infra-live-state-{ACCOUNT}-us-east-2"
STATE_OBJECT = f"{STATE_BUCKET}/cnesdata/prod/opentofu.tfstate"
REPOSITORY = f"arn:aws:ecr:us-east-2:{ACCOUNT}:repository/cnesdata-prod-processor"
STATIC = "arn:aws:s3:::cnesdata-prod-static-web"
DISTRIBUTION = f"arn:aws:cloudfront::{ACCOUNT}:distribution/EEXAMPLE000000"
MACHINE = f"arn:aws:states:us-east-2:{ACCOUNT}:stateMachine:cnesdata-prod"
ROLE = f"{IAM}:role/cnesdata-prod-{{}}"
BOUNDED = {"iam:PermissionsBoundary": BOUNDARY_ARN}
FREEZE_ROLE_RULE = re.compile(
    f"^arn:aws:iam::{ACCOUNT}:role/(cnesdata/([a-z0-9_-]+/)*)?cnesdata-"
    "((production|prod|staging|stage|development|dev|test|qa)-)*"
    "(api|recovery|promotion|application|scheduler|step-functions|athena|processor"
    "|processor-recovery|scheduler-recovery)"
    "(-(production|prod|staging|stage|development|dev|test|qa))*$"
)
FREEZE_EXCLUDED = re.compile("(^|[-/:])(audit|backup|health|readback)([-/:]|$)")
MOCK = (
    'mock_provider "aws" {\n  mock_resource "aws_iam_policy" {\n'
    f'    defaults = {{ arn = "{IAM}:policy/mocked" }}\n  }}\n}}\n'
    "override_resource {\n  target = aws_iam_role.promotion\n"
    f'  values = {{ arn = "{ROLE_ARN}" }}\n}}\n'
    f'run "{RUN}" {{\n  command = plan\n}}\n'
)
ALLOWED = [
    ("s3:GetObject", STATE_OBJECT, {}),
    ("s3:PutObject", STATE_OBJECT, {}),
    ("s3:PutObject", f"{STATE_OBJECT}.tflock", {}),
    ("s3:DeleteObject", f"{STATE_OBJECT}.tflock", {}),
    ("s3:ListBucket", STATE_BUCKET, {"s3:prefix": "cnesdata/prod/opentofu.tfstate.tflock"}),
    ("ecr:GetAuthorizationToken", "*", {}),
    ("ecr:PutImage", REPOSITORY, {}),
    ("ecr:CompleteLayerUpload", REPOSITORY, {}),
    ("s3:PutObject", f"{STATIC}/index.html", {}),
    ("s3:ListBucketVersions", STATIC, {}),
    ("cloudfront:CreateInvalidation", DISTRIBUTION, {}),
    ("states:ValidateStateMachineDefinition", "*", {}),
    ("ecs:DescribeTaskDefinition", "*", {}),
    ("s3:GetBucketPolicy", "arn:aws:s3:::cnesdata-prod-data", {}),
    ("iam:GetRolePolicy", ROLE.format("step-functions"), {}),
    ("ecs:RegisterTaskDefinition", "*", {}),
    ("ecs:TagResource", "*", {"ecs:CreateAction": "RegisterTaskDefinition"}),
    ("iam:PassRole", ROLE.format("processor-unit"),
     {"iam:PassedToService": "ecs-tasks.amazonaws.com"}),
    ("iam:PassRole", ROLE.format("processor-execution"),
     {"iam:PassedToService": "ecs-tasks.amazonaws.com"}),
    ("states:UpdateStateMachine", MACHINE, {}),
    ("iam:PassRole", ROLE.format("step-functions"),
     {"iam:PassedToService": "states.amazonaws.com"}),
    ("iam:PutRolePolicy", ROLE.format("step-functions"), {}),
    ("iam:PutRolePolicy", ROLE.format("canary-verifier"), {}),
    ("iam:CreateRole", ROLE.format("new-worker"), BOUNDED),
    ("iam:PutRolePolicy", ROLE.format("new-worker"), BOUNDED),
    ("iam:TagRole", ROLE.format("new-worker"), {}),
]
DENIED = [
    ("s3:GetObject", f"{STATE_BUCKET}/cnesdata/deployer/opentofu.tfstate", {}),
    ("s3:PutObject", f"{STATE_BUCKET}/shared/other.tfstate", {}),
    ("s3:ListBucket", STATE_BUCKET, {"s3:prefix": "shared/"}),
    ("s3:GetObject", "arn:aws:s3:::cnesdata-prod-data/serving/x.json", {}),
    ("s3:DeleteObject", f"{STATIC}/index.html", {}),
    ("ecr:PutImage", f"arn:aws:ecr:us-east-2:{ACCOUNT}:repository/other", {}),
    ("ecs:TagResource", "*", {}),
    ("ecs:RunTask", "*", {}),
    ("states:StartExecution", MACHINE, {}),
    ("states:UpdateStateMachine", f"{MACHINE}-other", {}),
    ("states:CreateStateMachine", MACHINE, {}),
    ("scheduler:CreateSchedule", "*", {}),
    ("iam:PassRole", ROLE.format("processor-unit"),
     {"iam:PassedToService": "lambda.amazonaws.com"}),
    ("iam:PassRole", ROLE.format("api"), {"iam:PassedToService": "ecs-tasks.amazonaws.com"}),
    ("iam:CreateRole", ROLE.format("new-worker"), {}),
    ("iam:CreateRole", ROLE.format("new-worker"), {"iam:PermissionsBoundary": f"{IAM}:policy/x"}),
    ("iam:PutRolePolicy", ROLE.format("processor-unit"), {}),
    ("iam:PutRolePolicy", ROLE.format("api"), {}),
    ("iam:PutRolePolicy", f"{IAM}:role/limnopulse-worker", BOUNDED),
    ("iam:UpdateAssumeRolePolicy", ROLE.format("processor-unit"), {}),
    ("iam:AttachRolePolicy", ROLE.format("new-worker"), BOUNDED),
    ("iam:DeleteRolePermissionsBoundary", ROLE.format("new-worker"), BOUNDED),
    ("iam:CreatePolicyVersion", BOUNDARY_ARN, {}),
    ("iam:PutRolePolicy", ROLE_ARN, BOUNDED),
    ("iam:TagRole", ROLE_ARN, {}),
    ("iam:CreateRole", ROLE_ARN, BOUNDED),
    ("rolesanywhere:UpdateProfile", "*", {}),
    ("rolesanywhere:CreateTrustAnchor", "*", {}),
    ("sts:AssumeRole", ROLE.format("api"), {}),
    ("kms:Decrypt", "*", {}),
]


def _tree(module: Node) -> list[Node]:
    found = list(module.get("resources", []))
    for child in module.get("child_modules", []):
        found += _tree(child)
    return found


def _resources(plan: Node) -> list[Node]:
    return plan["planned_values"]["root_module"].get("resources", [])


def _resource(plan: Node, address: str) -> Node:
    return next(item["values"] for item in _resources(plan) if item["address"] == address)


def _statements(plan: Node, kind: str = "aws_iam_policy") -> dict[str, list[Node]]:
    return {
        item["values"]["name"]: json.loads(item["values"]["policy"])["Statement"]
        for item in _resources(plan) if item["type"] == kind
    }


def _promotion_statements(plan: Node) -> list[Node]:
    return [
        statement for name, statements in _statements(plan).items()
        if name.startswith(f"{ROLE_NAME}-") for statement in statements
    ]


@pytest.fixture(scope="module")
def deployer_plan(tofu_context: TofuContext, tmp_path_factory: pytest.TempPathFactory) -> Node:
    executable, environment = tofu_context
    local = environment | {"TF_DATA_DIR": str(tmp_path_factory.mktemp("deployer-data"))}
    directory = DEPLOYER_ROOT / ".terraform" / "deployer-tests"
    shutil.rmtree(directory, ignore_errors=True)
    directory.mkdir(parents=True)

    def tofu(*arguments: str) -> subprocess.CompletedProcess[str]:
        return subprocess.run(  # noqa: S603
            [executable, f"-chdir={DEPLOYER_ROOT}", *arguments],
            check=False, capture_output=True, env=local, text=True,
        )

    try:
        (directory / "suite.tftest.hcl").write_text(MOCK, encoding="utf-8")
        init = tofu("init", "-backend=false", "-input=false", "-lockfile=readonly")
        assert init.returncode == 0, init.stderr
        result = tofu("test", "-no-color", "-json", "-verbose",
                      "-test-directory=.terraform/deployer-tests", f"-var-file={TFVARS}")
    finally:
        shutil.rmtree(directory)
    assert result.returncode == 0, result.stdout[-4000:] + result.stderr
    events = [json.loads(line) for line in result.stdout.splitlines() if line.strip()]
    return next(event["test_plan"] for event in events if event.get("type") == "test_plan")


def test_nome_da_role_passa_na_regra_de_nomes_do_freeze() -> None:
    assert FREEZE_ROLE_RULE.fullmatch(ROLE_ARN)
    assert not FREEZE_EXCLUDED.search(ROLE_ARN)


def test_nome_da_role_nao_colide_com_role_do_env_prod(production_plan: NativePlan) -> None:
    plan = production_plan.plans[PRODUCTION_RUN]

    names = {
        item["values"]["name"] for item in _tree(plan["planned_values"]["root_module"])
        if item["type"] == "aws_iam_role"
    }

    assert "cnesdata-prod-promotion-fence-operator" in names
    assert ROLE_NAME not in names


def test_trust_aceita_so_o_cn_do_jenkins_no_trust_anchor_existente(deployer_plan: Node) -> None:
    role = _resource(deployer_plan, "aws_iam_role.promotion")
    (statement,) = json.loads(role["assume_role_policy"])["Statement"]

    assert role["name"] == ROLE_NAME
    assert role["max_session_duration"] == 3600
    assert statement["Principal"] == {"Service": "rolesanywhere.amazonaws.com"}
    assert statement["Condition"] == {
        "ArnEquals": {"aws:SourceArn": TRUST_ANCHOR},
        "StringEquals": {
            "aws:SourceAccount": ACCOUNT, "aws:PrincipalTag/x509Subject/CN": "cnesdata-jenkins",
        },
    }


def test_profile_dedicado_aponta_so_para_a_role(deployer_plan: Node) -> None:
    profile = _resource(deployer_plan, "aws_rolesanywhere_profile.promotion")

    assert profile["name"] == ROLE_NAME
    assert profile["role_arns"] == [ROLE_ARN]
    assert profile["enabled"] is True
    assert profile["duration_seconds"] == 3600


def test_root_nao_gerencia_trust_anchor(deployer_plan: Node) -> None:
    kinds = {item["type"] for item in _resources(deployer_plan)}

    assert kinds == {
        "aws_iam_role", "aws_rolesanywhere_profile", "aws_iam_policy",
        "aws_iam_role_policy_attachment",
    }


def test_state_proprio_no_mesmo_bucket_com_chave_distinta() -> None:
    roots = {name: (REPO_ROOT / f"infra/opentofu/env/{name}/versions.tf").read_text("utf-8")
             for name in ("prod", "deployer")}
    keys = {name: re.findall(r'^\s+key\s+=\s+"([^"]+)"', text, re.MULTILINE)
            for name, text in roots.items()}

    assert keys == {"prod": ["cnesdata/prod/opentofu.tfstate"],
                    "deployer": ["cnesdata/deployer/opentofu.tfstate"]}
    assert all("use_lockfile = true" in text and "bucket" not in text for text in roots.values())


@pytest.mark.parametrize(("action", "resource", "context"), ALLOWED)
def test_role_permite_o_necessario_para_promover(
    deployer_plan: Node, action: str, resource: str, context: dict[str, str]
) -> None:
    assert allowed(_promotion_statements(deployer_plan), action, resource, context)


@pytest.mark.parametrize(("action", "resource", "context"), DENIED)
def test_role_recusa_o_que_escala_ou_sai_do_escopo(
    deployer_plan: Node, action: str, resource: str, context: dict[str, str]
) -> None:
    assert not allowed(_promotion_statements(deployer_plan), action, resource, context)


def test_policies_cabem_no_limite_de_policy_gerenciada(deployer_plan: Node) -> None:
    sizes = {
        item["values"]["name"]: len("".join(item["values"]["policy"].split()))
        for item in _resources(deployer_plan) if item["type"] == "aws_iam_policy"
    }

    assert len(sizes) == 5
    assert {name: size for name, size in sizes.items() if size > 6144} == {}


def test_boundary_cobre_as_policies_inline_do_env_prod(
    deployer_plan: Node, production_plan: NativePlan
) -> None:
    boundary = _statements(deployer_plan)["cnesdata-prod-workload-boundary"]
    plan = production_plan.plans[PRODUCTION_RUN]

    grants = [
        (action, resource)
        for item in _tree(plan["planned_values"]["root_module"])
        if item["type"] == "aws_iam_role_policy"
        for statement in json.loads(item["values"]["policy"])["Statement"]
        if statement["Effect"] == "Allow"
        for action in (statement["Action"] if isinstance(statement["Action"], list)
                       else [statement["Action"]])
        for resource in (statement["Resource"] if isinstance(statement["Resource"], list)
                         else [statement["Resource"]])
    ]

    assert len(grants) > 50
    assert [grant for grant in grants if not allowed(boundary, *grant)] == []


@pytest.mark.parametrize(("action", "resource"), [
    ("iam:CreateRole", ROLE.format("x")), ("iam:PutRolePolicy", ROLE.format("x")),
    ("iam:AttachRolePolicy", ROLE.format("x")), ("sts:AssumeRole", ROLE.format("api")),
    ("kms:Decrypt", "*"), ("s3:GetObject", f"{STATE_OBJECT}"),
    ("dynamodb:Scan", f"arn:aws:dynamodb:us-east-2:{ACCOUNT}:table/limnopulse"),
    ("ecs:RunTask", f"arn:aws:ecs:us-east-2:{ACCOUNT}:task-definition/other:1"),
])
def test_boundary_nao_concede_iam_sts_nem_recurso_fora_do_produto(
    deployer_plan: Node, action: str, resource: str
) -> None:
    boundary = _statements(deployer_plan)["cnesdata-prod-workload-boundary"]

    assert not allowed(boundary, action, resource)


def test_exemplo_do_deployer_cobre_todas_as_variaveis_da_raiz() -> None:
    example = json.loads((DEPLOYER_ROOT / TFVARS).read_text(encoding="utf-8"))
    declared = "".join(path.read_text(encoding="utf-8") for path in DEPLOYER_ROOT.glob("*.tf"))

    assert set(example) - {"//"} == set(re.findall(r'^variable "(\w+)"', declared, re.MULTILINE))
