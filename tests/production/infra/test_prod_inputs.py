import json
import re
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any

import pytest

from tests.production.infra._prod_inputs_native import (
    LIVE_CONFIG,
    LIVE_DIGEST,
    PINNED_RUN,
    PROD_ROOT,
    PRODUCTION_RUN,
    TFVARS,
    UNIT_FAMILY,
    NativePlan,
    fixture_identities,  # noqa: F401
    fixture_production_plan,  # noqa: F401
    production_suite,
    resource_digests,
    run_production_suite,
)
from tests.production.infra.conftest import TofuArtifacts, TofuContext

type Node = dict[str, Any]

PLACEHOLDER_ACCOUNT = "111122223333"
ARN_ACCOUNT = re.compile(r"arn:aws:[a-z0-9-]+:[a-z0-9-]*:(\d{12}):")
LIVE_VALUED = {"shared_outputs"}
RELEASE_ROUTING = {
    "processor_unit_routing": "release",
    "processor_active_unit_task_definition_arn": None,
    "processor_retained_unit_task_definition_arns": [],
}
MACHINE = "module.processing.aws_sfn_state_machine.processor[0]"
STEP_POLICY = "module.processing.aws_iam_role_policy.step_functions_ecs[0]"
PINNED_REVISION = re.compile(r"task-definition/[\w-]+:\d+")
LIVE_DIGESTS = PROD_ROOT.parents[3] / "tests/production/infra/_live_plan_digests.json"
LIVE_NULL = {
    "demo_seed",
    "scheduler_recovery_task_definition_arn",
    "scheduler_audit_task_definition_arn",
}
LEGACY_DELIVERY_DESTROYS = {
    "module.processing.aws_iam_role_policy.canary_verifier_run_task[0]",
    *(
        f"module.runtime_iam.{kind}.{name}[0]"
        for kind in ("aws_iam_role", "aws_iam_role_policy")
        for name in (
            "canary_task",
            "canary_execution",
            "canary_seeder",
            "canary_verifier",
            "promotion_fence_operator",
        )
    ),
}
# Policy content changes awaiting the owner IAM apply; name and role (ForceNew) stay, so in place.
PENDING_POLICY_UPDATES = {
    "module.runtime_iam.aws_iam_role_policy.api[0]": "cnesdata-prod-api-runtime",
}
# Metric filter pattern awaiting the next production apply; in place, not an IAM change.
PENDING_FILTER_UPDATES = {
    'module.observability.aws_cloudwatch_log_metric_filter.processor["processor-degraded"]': (
        "cnesdata-prod-processor-degraded"
    ),
}


def _tfvars() -> Node:
    values = json.loads((PROD_ROOT / TFVARS).read_text(encoding="utf-8"))
    values.pop("//")
    return values


def _declared_variables() -> set[str]:
    text = "".join(path.read_text(encoding="utf-8") for path in PROD_ROOT.glob("*.tf"))
    return set(re.findall(r'^variable "(\w+)"', text, re.MULTILINE))


def _resources(plan: Node) -> list[Node]:
    def walk(module: Node) -> list[Node]:
        found = list(module.get("resources", []))
        for child in module.get("child_modules", []):
            found += walk(child)
        return found

    return walk(plan["planned_values"]["root_module"])


def _values(plan: Node, address: str) -> Node:
    return next(item["values"] for item in _resources(plan) if item["address"] == address)


def _addresses(plan: Node, prefix: str) -> set[str]:
    return {item["address"] for item in _resources(plan) if item["address"].startswith(prefix)}


def test_tfvars_de_exemplo_nao_e_carregado_automaticamente() -> None:
    automatic = [
        path.name
        for path in PROD_ROOT.iterdir()
        if path.name in {"terraform.tfvars", "terraform.tfvars.json"}
        or path.name.endswith((".auto.tfvars", ".auto.tfvars.json"))
    ]

    assert automatic == []
    assert (PROD_ROOT / TFVARS).is_file()


def test_tfvars_reais_ficam_fora_do_git_e_so_o_exemplo_e_versionado(
    git_ignored_paths: Callable[[Sequence[str]], set[str]],
) -> None:
    root = "infra/opentofu/env"
    examples = [f"{root}/{name}/{name}.tfvars.example.json" for name in ("prod", "deployer")]
    private = [
        f"{root}/{name}/{file}"
        for name in ("prod", "deployer")
        for file in (f"{name}.tfvars.json", "terraform.tfvars.json", "prod.auto.tfvars.json")
    ]

    assert git_ignored_paths([*examples, *private]) == set(private)


def test_exemplo_cobre_todas_as_variaveis_da_raiz_menos_o_digest() -> None:
    assert set(_tfvars()) == _declared_variables() - {"image_digest"}


def test_exemplo_mantem_valor_onde_o_estado_vivo_tem_valor() -> None:
    values = _tfvars()
    fixed = {name: value for name, value in values.items() if name not in RELEASE_ROUTING}

    assert {name for name, value in fixed.items() if value is not None} == LIVE_VALUED
    assert {name for name, value in fixed.items() if value is None} == LIVE_NULL


def test_exemplo_roteia_a_unit_para_a_revisao_da_release() -> None:
    values = _tfvars()

    assert {name: values[name] for name in RELEASE_ROUTING} == RELEASE_ROUTING


def test_exemplo_e_fixture_so_usam_a_conta_placeholder() -> None:
    texts = [(PROD_ROOT / TFVARS).read_text(encoding="utf-8"), LIVE_CONFIG.read_text("utf-8")]

    assert {account for text in texts for account in ARN_ACCOUNT.findall(text)} == {
        PLACEHOLDER_ACCOUNT
    }


def test_fixture_do_config_vivo_e_json_canonico_de_strings() -> None:
    raw = LIVE_CONFIG.read_bytes()
    config = json.loads(raw)

    assert json.dumps(config, sort_keys=True, separators=(",", ":")).encode() == raw
    assert all(isinstance(value, str) for value in config.values())


def test_exemplo_passa_as_validacoes_das_variaveis_no_plano_com_o_digest_vivo(
    production_plan: NativePlan,
) -> None:
    errors = [item for item in production_plan.diagnostics if '"severity":"error"' in item]

    assert errors == [], errors
    assert production_plan.statuses == {PRODUCTION_RUN: "pass", PINNED_RUN: "pass"}


def test_plano_de_producao_mantem_o_conjunto_vivo_de_recursos(
    production_plan: NativePlan,
) -> None:
    plan = production_plan.plans[PRODUCTION_RUN]

    assert _addresses(plan, "module.processing.aws_ecs_task_definition.") == {
        f'module.processing.aws_ecs_task_definition.processor["{mode}"]'
        for mode in ("unit", "recovery", "audit")
    }
    assert _addresses(plan, MACHINE) == {MACHINE}
    assert _addresses(plan, "module.processing.aws_s3_bucket.canary") != set()
    assert _addresses(plan, "module.schedulers.aws_scheduler_schedule") == set()
    assert {
        item["address"]
        for item in _resources(plan)
        if re.match(
            r"module\.runtime_iam\.\w+\.(static|mode|ecr|demo|canary|promotion)_", item["address"]
        )
        or (item["type"].startswith("aws_iam_") and "canary" in item["address"])
    } == set()


def test_state_machine_roda_a_unit_registrada_no_mesmo_apply(
    production_plan: NativePlan,
) -> None:
    plan = production_plan.plans[PRODUCTION_RUN]
    definition = _values(plan, MACHINE)["definition"]

    assert re.findall(r"task-definition/[\w-]+:\d+", definition) == [
        "task-definition/cnesdata-prod-processor-unit:55",
    ]


def test_step_functions_roda_qualquer_revisao_da_familia_da_unit(
    production_plan: NativePlan,
) -> None:
    plan = production_plan.plans[PRODUCTION_RUN]
    statements = json.loads(_values(plan, STEP_POLICY)["policy"])["Statement"]

    assert [item["Resource"] for item in statements if item["Action"] == "ecs:RunTask"] == [
        [f"{UNIT_FAMILY}:*"],
    ]


@pytest.mark.parametrize("run", [PRODUCTION_RUN, PINNED_RUN])
def test_policies_iam_nao_fixam_revisao_de_task_definition_em_nenhum_modo(
    production_plan: NativePlan, run: str
) -> None:
    plan = production_plan.plans[run]
    pinned = {
        item["address"]: PINNED_REVISION.findall(item["values"]["policy"])
        for item in _resources(plan)
        if item["type"] == "aws_iam_role_policy"
    }

    assert len(pinned) >= 10
    assert {address: found for address, found in pinned.items() if found} == {}


def test_release_no_digest_vivo_difere_da_fixa_so_na_sfn(production_plan: NativePlan) -> None:
    release, pinned = (
        {item["address"]: item["values"] for item in _resources(production_plan.plans[run])}
        for run in (PRODUCTION_RUN, PINNED_RUN)
    )

    assert set(release) == set(pinned)
    assert {address for address in release if release[address] != pinned[address]} == {MACHINE}


def test_plano_contra_o_vivo_so_destroi_o_iam_antigo_e_atualiza_o_declarado(
    production_plan: NativePlan,
) -> None:
    live = json.loads(LIVE_DIGESTS.read_text(encoding="utf-8"))
    plan = production_plan.plans[PRODUCTION_RUN]
    head = resource_digests(plan)
    pending = PENDING_POLICY_UPDATES | PENDING_FILTER_UPDATES

    assert set(live) - set(head) == LEGACY_DELIVERY_DESTROYS
    assert set(head) - set(live) == set()
    assert {address for address in head if head[address] != live[address]} == set(pending)
    assert {address: _values(plan, address)["name"] for address in pending} == pending


def test_destroys_do_delivery_antigo_sao_so_roles_e_policies_inline() -> None:
    kinds = {address.split(".")[-2] for address in LEGACY_DELIVERY_DESTROYS}

    assert kinds == {"aws_iam_role", "aws_iam_role_policy"}
    assert len(LEGACY_DELIVERY_DESTROYS) == 11


def test_variante_fixa_mantem_a_sfn_na_unit_viva_e_autoriza_a_familia_da_unit(
    production_plan: NativePlan,
) -> None:
    plan = production_plan.plans[PINNED_RUN]
    definition = _values(plan, MACHINE)["definition"]
    run_task = [
        item["Resource"]
        for item in json.loads(_values(plan, STEP_POLICY)["policy"])["Statement"]
        if item["Action"] == "ecs:RunTask"
    ]

    assert re.findall(r"task-definition/[\w-]+:\d+", definition) == [
        "task-definition/cnesdata-prod-processor-unit:3",
    ]
    assert run_task == [[f"{UNIT_FAMILY}:*"]]


@pytest.mark.parametrize(
    ("label", "variables", "code"),
    [
        (
            "roteamento_desconhecido",
            {"processor_unit_routing": "latest"},
            "processor_unit_routing=expected_pinned_or_release",
        ),
        (
            "release_com_unit_fixa",
            {
                "processor_active_unit_task_definition_arn": f"{UNIT_FAMILY}:3",
                "processor_retained_unit_task_definition_arns": [f"{UNIT_FAMILY}:3"],
            },
            "release_routing=expected_no_pinned_revisions",
        ),
    ],
)
def test_roteamento_invalido_e_recusado(  # noqa: PLR0913
    tofu_context: TofuContext, identities: str, label: str, variables: Node, code: str
) -> None:
    suite = production_suite({label: variables}, identities)
    refused = run_production_suite(
        tofu_context, label, suite, (f"-var-file={TFVARS}", f"-var=image_digest={LIVE_DIGEST}")
    )

    assert refused.result.returncode != 0
    assert any(code in item for item in refused.diagnostics)


def test_release_sem_digest_e_recusada(tofu_context: TofuContext, identities: str) -> None:
    suite = production_suite({"release_sem_digest": {}}, identities)
    refused = run_production_suite(tofu_context, "sem-digest", suite, (f"-var-file={TFVARS}",))

    assert refused.result.returncode != 0
    assert any("release_routing=requires_image_digest" in item for item in refused.diagnostics)


def test_api_runtime_config_tem_as_chaves_do_config_vivo(production_plan: NativePlan) -> None:
    outputs = production_plan.plans[PRODUCTION_RUN]["planned_values"]["outputs"]

    assert sorted(outputs["api_runtime_config"]["value"]) == sorted(
        json.loads(LIVE_CONFIG.read_bytes())
    )


def test_api_runtime_config_reproduz_o_config_vivo(production_plan: NativePlan) -> None:
    outputs = production_plan.plans[PRODUCTION_RUN]["planned_values"]["outputs"]
    rendered = json.dumps(
        outputs["api_runtime_config"]["value"], sort_keys=True, separators=(",", ":")
    ).encode()

    assert rendered == LIVE_CONFIG.read_bytes()


def test_saidas_do_contrato_de_promocao_derivam_dos_modulos(
    tofu_artifacts: TofuArtifacts,
) -> None:
    configuration: Node = tofu_artifacts["configuration"]
    configured = configuration["root_module"]["outputs"]
    references = {
        name: configured[name]["expression"].get("references", [])
        for name in (
            "dashboard_bucket_name",
            "cloudfront_distribution_id",
            "processor_repository_uri",
        )
    }

    assert "module.static_web.bucket_name" in references["dashboard_bucket_name"]
    assert "module.static_web.distribution_id" in references["cloudfront_distribution_id"]
    assert "module.processor_registry.repository_uri" in references["processor_repository_uri"]


def test_plano_sem_o_tfvars_de_producao_e_recusado(
    tofu_context: TofuContext, identities: str
) -> None:
    suite = production_suite({"sem_tfvars": {}}, identities)
    missing = run_production_suite(
        tofu_context, "missing", suite, (f"-var=image_digest={LIVE_DIGEST}",)
    )

    assert missing.result.returncode != 0
    assert any("shared_outputs" in item for item in missing.diagnostics)


def test_exemplo_com_valor_invalido_e_recusado_no_plano(
    tofu_context: TofuContext, identities: str, tmp_path: Path
) -> None:
    values = _tfvars()
    broken = {**values, "shared_outputs": {**values["shared_outputs"], "schema_version": 1}}
    tfvars = tmp_path / "broken.tfvars.json"
    tfvars.write_text(json.dumps(broken), encoding="utf-8")
    suite = production_suite({"exemplo_invalido": {}}, identities)
    refused = run_production_suite(
        tofu_context, "broken", suite, (f"-var-file={tfvars}", f"-var=image_digest={LIVE_DIGEST}")
    )

    assert refused.result.returncode != 0
    assert any("shared_outputs.schema_version" in item for item in refused.diagnostics)
