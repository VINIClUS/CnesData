import json
import re

import pytest

from tests.production.infra._deployer_native import (
    API_NAME,
    API_ROLE_ARN,
    DEPLOYER_ROOT,
    EXAMPLE_IDENTITY,
    IMPORTS,
    INVALID_IDENTITIES,
    TRUST_ANCHOR,
    DeployerCopy,
    Node,
    fixture_deployer_copy,  # noqa: F401
    fixture_deployer_events,  # noqa: F401
    fixture_deployer_plan,  # noqa: F401
    run_statuses,
    run_tofu,
)
from tests.production.infra._prod_inputs_native import (
    ACCOUNT,
    PRODUCTION_RUN,
    NativePlan,
    fixture_identities,  # noqa: F401
    fixture_production_plan,  # noqa: F401
)
from tests.production.infra.conftest import TofuContext

ADOPTED = {
    "aws_rolesanywhere_trust_anchor.ca",
    "aws_iam_role.api",
    "aws_rolesanywhere_profile.api",
}
ROLE_POLICY_TYPES = {
    "aws_iam_role_policy",
    "aws_iam_role_policy_attachment",
    "aws_iam_role_policies_exclusive",
    "aws_iam_role_policy_attachments_exclusive",
    "aws_iam_policy_attachment",
}
IMPORT_BLOCK = re.compile(r"^import \{\n(?P<body>.*?)^\}", re.MULTILINE | re.DOTALL)
ATTRIBUTE = re.compile(r"^\s+(\w+)\s+=\s+(\S+)$", re.MULTILINE)
IMPORT_START = re.compile(r"^\s*import\s*\{", re.MULTILINE)
ACCOUNT_LITERAL = re.compile(r"(?<![0-9])[0-9]{12}(?![0-9])")


def _tree(module: Node) -> list[Node]:
    found = list(module.get("resources", []))
    for child in module.get("child_modules", []):
        found += _tree(child)
    return found


def _resource(plan: Node, address: str) -> Node:
    return next(
        item["values"]
        for item in plan["planned_values"]["root_module"]["resources"]
        if item["address"] == address
    )


def _configured(plan: Node) -> dict[str, Node]:
    return {item["address"]: item for item in plan["configuration"]["root_module"]["resources"]}


def _role_policy_owners(plan: Node) -> list[str]:
    return sorted(
        item["address"]
        for item in _tree(plan["planned_values"]["root_module"])
        if item["type"] in ROLE_POLICY_TYPES and item["values"].get("role") == API_NAME
    )


def test_trust_anchor_adotado_usa_o_bundle_da_ca_publica(deployer_plan: Node) -> None:
    anchor = _resource(deployer_plan, "aws_rolesanywhere_trust_anchor.ca")

    assert anchor["name"] == "cnesdata-prod-ra-ca"
    assert anchor["enabled"] is True
    assert anchor["source"] == [
        {
            "source_type": "CERTIFICATE_BUNDLE",
            "source_data": [
                {
                    "acm_pca_arn": None,
                    "x509_certificate_data": EXAMPLE_IDENTITY["ca_certificate_pem"],
                }
            ],
        }
    ]


def test_role_da_api_aceita_so_o_leaf_da_api_ate_o_next_update_da_crl(
    deployer_plan: Node,
) -> None:
    role = _resource(deployer_plan, "aws_iam_role.api")
    (statement,) = json.loads(role["assume_role_policy"])["Statement"]

    assert role["name"] == API_NAME
    assert role["max_session_duration"] == 3600
    assert statement["Effect"] == "Allow"
    assert statement["Principal"] == {"Service": "rolesanywhere.amazonaws.com"}
    assert statement["Action"] == ["sts:AssumeRole", "sts:SetSourceIdentity", "sts:TagSession"]
    assert statement["Condition"] == {
        "ArnEquals": {"aws:SourceArn": TRUST_ANCHOR},
        "StringEquals": {
            "aws:SourceAccount": ACCOUNT,
            "aws:PrincipalTag/x509Subject/CN": API_NAME,
            "aws:PrincipalTag/x509SAN/URI": "spiffe://cnesdata/prod/api",
        },
        "DateLessThan": {"aws:CurrentTime": EXAMPLE_IDENTITY["crl_next_update"]},
    }


def test_role_da_api_fica_sem_descricao_caminho_e_boundary_como_no_delivery(
    deployer_plan: Node,
) -> None:
    role = _resource(deployer_plan, "aws_iam_role.api")

    assert [role[key] for key in ("description", "path", "permissions_boundary")] == [None] * 3


def test_profile_da_api_aponta_so_para_a_role_da_api_por_uma_hora(deployer_plan: Node) -> None:
    profile = _resource(deployer_plan, "aws_rolesanywhere_profile.api")
    unset = ("managed_policy_arns", "session_policy", "require_instance_properties")

    assert profile["name"] == API_NAME
    assert profile["enabled"] is True
    assert profile["role_arns"] == [API_ROLE_ARN]
    assert profile["duration_seconds"] == 3600
    assert profile["accept_role_session_name"] is False
    assert [profile[key] for key in unset] == [None] * 3


def test_identidade_adotada_usa_provider_sem_default_tags(deployer_plan: Node) -> None:
    configured = _configured(deployer_plan)
    providers = deployer_plan["configuration"]["provider_config"]

    assert {address: configured[address]["provider_config_key"] for address in ADOPTED} == (
        dict.fromkeys(ADOPTED, "aws.identity")
    )
    assert "default_tags" in providers["aws"]["expressions"]
    assert "default_tags" not in providers["aws.identity"].get("expressions", {})
    assert [address for address in ADOPTED if "tags" in configured[address]["expressions"]] == []


def test_policy_da_role_da_api_tem_um_dono_so_no_env_prod(
    deployer_plan: Node,
    production_plan: NativePlan,
) -> None:
    prod = production_plan.plans[PRODUCTION_RUN]
    role = _configured(deployer_plan)["aws_iam_role.api"]["expressions"]

    assert _role_policy_owners(prod) == ["module.runtime_iam.aws_iam_role_policy.api[0]"]
    assert _role_policy_owners(deployer_plan) == []
    assert {"inline_policy", "managed_policy_arns"} & set(role) == set()


def test_imports_adotam_os_tres_recursos_pelo_provider_sem_tags() -> None:
    text = (DEPLOYER_ROOT / IMPORTS).read_text(encoding="utf-8")
    blocks = [dict(ATTRIBUTE.findall(match["body"])) for match in IMPORT_BLOCK.finditer(text)]

    assert len(IMPORT_START.findall(text)) == len(blocks) == 3
    assert {block["to"]: (block["provider"], block["id"]) for block in blocks} == {
        "aws_rolesanywhere_trust_anchor.ca": ("aws.identity", "var.api_identity.trust_anchor_id"),
        "aws_iam_role.api": ("aws.identity", "local.api_name"),
        "aws_rolesanywhere_profile.api": ("aws.identity", "var.api_identity.profile_id"),
    }


def test_so_o_arquivo_de_imports_que_o_plan_mockado_exclui_tem_import() -> None:
    others = [path for path in DEPLOYER_ROOT.glob("*.tf") if path.name != IMPORTS]

    assert [path.name for path in others if IMPORT_START.search(path.read_text("utf-8"))] == []


def test_root_do_deployer_nao_tem_id_de_conta() -> None:
    texts = {path.name: path.read_text("utf-8") for path in DEPLOYER_ROOT.glob("*.tf")}

    assert sorted(name for name, text in texts.items() if ACCOUNT_LITERAL.search(text)) == []


def test_validate_do_root_real_aceita_os_imports(
    tofu_context: TofuContext,
    deployer_copy: DeployerCopy,
) -> None:
    result = run_tofu(
        tofu_context, DEPLOYER_ROOT, deployer_copy.data_dir, "validate", "-json", "-no-color"
    )
    report = json.loads(result.stdout)

    assert report["valid"] is True, report["diagnostics"]
    assert report["error_count"] == 0


@pytest.mark.parametrize("run", sorted(INVALID_IDENTITIES))
def test_identidade_invalida_e_recusada_na_validacao(
    deployer_events: list[Node],
    run: str,
) -> None:
    assert run_statuses(deployer_events)[run] == "pass"
