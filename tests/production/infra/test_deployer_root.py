import json
import re
import shutil
import subprocess
from pathlib import Path
from typing import Any

import pytest

from tests.production.infra._boto3_calls import boto3_calls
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
EVERYTHING = {"Effect": "Allow", "Action": "*", "Resource": "*"}
POOL = f"arn:aws:cognito-idp:us-east-2:{ACCOUNT}:userpool/us-east-2_Example00"
CERTIFICATE = f"arn:aws:acm:us-east-1:{ACCOUNT}:certificate/00000000-0000-4000-8000-000000000006"
ORIGIN_ACCESS = f"arn:aws:cloudfront::{ACCOUNT}:origin-access-control/EEXAMPLEOAC000"
LAMBDA = f"arn:aws:lambda:us-east-2:{ACCOUNT}:function:{{}}"
LOG_GROUP = f"arn:aws:logs:us-east-2:{ACCOUNT}:log-group:{{}}"
EVIDENCE = f"arn:aws:s3:::cnesdata-prod-evidence-{ACCOUNT}-us-east-2"
GLOBAL_READS = {
    "acm:ListCertificates", "cloudwatch:DescribeAlarms", "cloudwatch:DescribeAlarmHistory",
    "cloudwatch:ListTagsForResource", "logs:DescribeLogGroups", "ecs:DescribeTaskDefinition",
    "cognito-idp:DescribeUserPoolDomain", "states:ValidateStateMachineDefinition",
    "ec2:DescribeVpcs", "ec2:DescribeVpcAttribute", "ec2:DescribeSubnets",
    "ec2:DescribeSecurityGroups", "ec2:DescribeSecurityGroupRules",
    "ec2:DescribeInternetGateways", "ec2:DescribeRouteTables", "ec2:DescribeVpcEndpoints",
    "ec2:DescribePrefixLists", "ec2:DescribeNetworkAcls",
}
UNSCOPED_ALLOWED = GLOBAL_READS | {
    "ecr:GetAuthorizationToken", "ecs:RegisterTaskDefinition", "ecs:TagResource",
}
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
    ("s3:ListTagsForResource", "arn:aws:s3:::cnesdata-prod-data", {}),
    ("lambda:GetFunction", LAMBDA.format("cnesdata-prod-athena-cutoff"), {}),
    ("lambda:GetPolicy", LAMBDA.format("cnesdata-prod-athena-cutoff"), {}),
    ("cognito-idp:DescribeUserPool", POOL, {}),
    ("cognito-idp:DescribeUserPoolClient", POOL, {}),
    ("cognito-idp:DescribeUserPoolDomain", "*", {}),
    ("acm:DescribeCertificate", CERTIFICATE, {}),
    ("cloudfront:GetOriginAccessControl", ORIGIN_ACCESS, {}),
    ("cloudfront:GetDistributionConfig", DISTRIBUTION, {}),
    ("cloudfront:GetFunction",
     f"arn:aws:cloudfront::{ACCOUNT}:function/cnesdata-prod-static-web", {}),
    ("wafv2:GetWebACL",
     f"arn:aws:wafv2:us-east-1:{ACCOUNT}:global/webacl/cnesdata-prod-static-web/x-1", {}),
    ("dynamodb:DescribeTable",
     f"arn:aws:dynamodb:us-east-2:{ACCOUNT}:table/cnesdata-prod-canary", {}),
    ("logs:DescribeMetricFilters", LOG_GROUP.format("/ecs/cnesdata-prod-processor"), {}),
    ("sns:GetSubscriptionAttributes",
     f"arn:aws:sns:us-east-2:{ACCOUNT}:cnesdata-prod-athena-cutoff:x-1", {}),
    ("ecs:DescribeClusters",
     f"arn:aws:ecs:us-east-2:{ACCOUNT}:cluster/cnesdata-prod-processor", {}),
    ("events:DescribeRule", f"arn:aws:events:us-east-2:{ACCOUNT}:rule/cnesdata-prod-unit-x", {}),
    ("athena:GetWorkGroup", f"arn:aws:athena:us-east-2:{ACCOUNT}:workgroup/cnesdata-prod-op", {}),
    ("states:DescribeStateMachine", MACHINE, {}),
    ("ec2:DescribeVpcs", "*", {}),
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
    ("iam:CreateRole", ROLE.format("new-worker"), BOUNDED),
    ("iam:PutRolePolicy", ROLE.format("step-functions"), {}),
    ("iam:PutRolePolicy", ROLE.format("canary-verifier"), {}),
    ("iam:DeleteRolePolicy", ROLE.format("step-functions"), {}),
    ("iam:PutRolePermissionsBoundary", ROLE.format("api"), BOUNDED),
    ("iam:PutRolePolicy", ROLE.format("new-worker"), BOUNDED),
    ("iam:TagRole", ROLE.format("new-worker"), {}),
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
    ("lambda:GetFunction", LAMBDA.format("limnopulse-worker"), {}),
    ("lambda:GetFunction", f"arn:aws:lambda:us-east-1:{ACCOUNT}:function:cnesdata-prod-x", {}),
    ("cognito-idp:DescribeUserPoolClient",
     f"arn:aws:cognito-idp:us-east-2:{ACCOUNT}:userpool/us-east-2_Other0000", {}),
    ("cognito-idp:DescribeUserPool",
     f"arn:aws:cognito-idp:us-east-2:{ACCOUNT}:userpool/us-east-2_Other0000", {}),
    ("acm:DescribeCertificate",
     f"arn:aws:acm:us-east-1:{ACCOUNT}:certificate/99999999-9999-4999-8999-999999999999", {}),
    ("cloudfront:GetOriginAccessControl",
     f"arn:aws:cloudfront::{ACCOUNT}:origin-access-control/EOTHER0000000", {}),
    ("dynamodb:DescribeTable", f"arn:aws:dynamodb:us-east-2:{ACCOUNT}:table/limnopulse", {}),
    ("dynamodb:DescribeTable", "arn:aws:dynamodb:us-east-2:999999999999:table/cnesdata-prod-x", {}),
    ("s3:GetBucketPolicy", EVIDENCE, {}),
    ("s3:ListBucket", EVIDENCE, {}),
    ("logs:DescribeMetricFilters", LOG_GROUP.format("/ecs/limnopulse"), {}),
    ("iam:GetRolePolicy", f"{IAM}:role/limnopulse-worker", {}),
    ("sns:GetTopicAttributes", f"arn:aws:sns:us-east-2:{ACCOUNT}:limnopulse", {}),
]
PROMOTE_MODULES = [*sorted((REPO_ROOT / "deploy/dashboard").glob("*.py")),
                   REPO_ROOT / "deploy/smoke.py"]
PROMOTE_CALLS = boto3_calls(REPO_ROOT, PROMOTE_MODULES)
CALL_RESOURCES = {
    "bucket": (("bucket", STATIC),),
    "object": (("index.html", f"{STATIC}/index.html"), ("asset", f"{STATIC}/assets/app.js")),
    "distribution": (("distribution", DISTRIBUTION),),
    "task_definition": (("task_definition",
                         f"arn:aws:ecs:us-east-2:{ACCOUNT}:task-definition/cnesdata-prod-unit:1"),),
}
CALL_ACTIONS = {
    "s3.list_object_versions": (("s3:ListBucketVersions", "bucket"),),
    "s3.list_multipart_uploads": (("s3:ListBucketMultipartUploads", "bucket"),),
    "s3.list_parts": (("s3:ListMultipartUploadParts", "object"),),
    "s3.head_object@version": (("s3:GetObject", "object"), ("s3:GetObjectVersion", "object")),
    # Without s3:ListBucket a HeadObject of an absent key is 403, never the 404 rollback expects.
    "s3.head_object": (("s3:GetObject", "object"), ("s3:ListBucket", "bucket")),
    "s3.get_object": (("s3:GetObject", "object"),),
    "s3.put_object": (("s3:PutObject", "object"),),
    # Rollback copies a pinned VersionId passed inside CopySource.
    "s3.copy_object": (("s3:GetObject", "object"), ("s3:GetObjectVersion", "object"),
                       ("s3:PutObject", "object")),
    "cloudfront.create_invalidation": (("cloudfront:CreateInvalidation", "distribution"),),
    "ecs.describe_task_definition": (("ecs:DescribeTaskDefinition", "task_definition"),),
}
CALL_CASES = [
    pytest.param(action, resource, id=f"{call.path}:{call.line}:{action}:{label}")
    for call in PROMOTE_CALLS
    for action, kind in CALL_ACTIONS.get(call.key, ())
    for label, resource in CALL_RESOURCES[kind]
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


def _listed(value: str | list[str]) -> list[str]:
    return value if isinstance(value, list) else [value]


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


def test_inventario_boto3_do_promote_tem_acao_iam_mapeada() -> None:
    assert {call.key for call in PROMOTE_CALLS} == set(CALL_ACTIONS)


@pytest.mark.parametrize(("action", "resource"), CALL_CASES)
def test_role_permite_cada_chamada_boto3_do_promote(
    deployer_plan: Node, action: str, resource: str
) -> None:
    assert allowed(_promotion_statements(deployer_plan), action, resource)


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

    assert len(sizes) == 4
    assert {name: size for name, size in sizes.items() if size > 6144} == {}


@pytest.mark.parametrize(("action", "resource"), [
    ("iam:CreateRole", ROLE.format("x")), ("iam:PutRolePolicy", ROLE.format("step-functions")),
    ("iam:DeleteRolePolicy", ROLE.format("canary-verifier")),
    ("iam:PutRolePermissionsBoundary", ROLE.format("api")),
    ("iam:AttachRolePolicy", ROLE.format("x")), ("iam:UpdateAssumeRolePolicy", ROLE.format("x")),
    ("iam:TagRole", ROLE.format("x")), ("iam:CreatePolicyVersion", f"{IAM}:policy/x"),
    ("iam:CreateUser", f"{IAM}:user/x"), ("iam:AddRoleToInstanceProfile", f"{IAM}:x"),
    ("iam:DisableOrganizationsRootSessions", "*"),
    ("iam:DisableOutboundWebIdentityFederation", "*"),
    ("rolesanywhere:UpdateProfile", "*"), ("sts:AssumeRole", ROLE.format("api")),
])
def test_guard_nega_escrita_iam_mesmo_diante_de_allow_amplo(
    deployer_plan: Node, action: str, resource: str
) -> None:
    guard = _statements(deployer_plan)[f"{ROLE_NAME}-guard"]

    assert not allowed([*guard, EVERYTHING], action, resource)


def test_guard_nao_bloqueia_pass_role_nem_leitura_iam(deployer_plan: Node) -> None:
    guard = _statements(deployer_plan)[f"{ROLE_NAME}-guard"]

    assert allowed([*guard, EVERYTHING], "iam:PassRole", ROLE.format("processor-unit"))
    assert allowed([*guard, EVERYTHING], "iam:GetRolePolicy", ROLE.format("step-functions"))


def test_deployer_nao_cria_boundary_nem_policy_alem_das_da_role(deployer_plan: Node) -> None:
    names = set(_statements(deployer_plan))

    assert all(name.startswith(f"{ROLE_NAME}-") for name in names), names


def test_allow_em_recurso_curinga_so_tem_leitura_global_e_escrita_sem_escopo(
    deployer_plan: Node,
) -> None:
    unscoped = {
        action
        for statement in _promotion_statements(deployer_plan)
        if statement["Effect"] == "Allow" and "*" in _listed(statement["Resource"])
        for action in _listed(statement["Action"])
    }

    assert unscoped - UNSCOPED_ALLOWED == set()


def test_exemplo_do_deployer_cobre_todas_as_variaveis_da_raiz() -> None:
    example = json.loads((DEPLOYER_ROOT / TFVARS).read_text(encoding="utf-8"))
    declared = "".join(path.read_text(encoding="utf-8") for path in DEPLOYER_ROOT.glob("*.tf"))

    assert set(example) - {"//"} == set(re.findall(r'^variable "(\w+)"', declared, re.MULTILINE))
