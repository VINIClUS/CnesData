import json
import re
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any

import pytest

from tests.production.infra._prod_inputs_native import (
    LIVE_CONFIG,
    LIVE_DIGEST,
    PROD_ROOT,
    TFVARS,
    UNIT_FAMILY,
    NativePlan,
    live_identities,
    production_suite,
    run_production_suite,
)
from tests.production.infra.conftest import TofuArtifacts, TofuContext

type Node = dict[str, Any]

PLACEHOLDER_ACCOUNT = "111122223333"
ARN_ACCOUNT = re.compile(r"arn:aws:[a-z0-9-]+:[a-z0-9-]*:(\d{12}):")
LIVE_VALUED = {
    "shared_outputs", "canary_release_id", "canary_storage_enabled",
    "canary_trusted_principal_arn", "processor_active_unit_task_definition_arn",
    "processor_retained_unit_task_definition_arns",
}
LIVE_NULL = {
    "static_promotion", "mode_canary", "ecr_promotion", "demo_seed",
    "scheduler_recovery_task_definition_arn", "scheduler_audit_task_definition_arn",
}
PRODUCTION_RUN = "producao_com_digest_vivo"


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


def _addresses(plan: Node, prefix: str) -> set[str]:
    return {item["address"] for item in _resources(plan) if item["address"].startswith(prefix)}


@pytest.fixture(name="identities", scope="module")
def fixture_identities(tofu_artifacts: TofuArtifacts) -> str:
    return live_identities(tofu_artifacts["configuration"], tofu_artifacts["schema"])


@pytest.fixture(scope="module")
def production_plan(tofu_context: TofuContext, identities: str) -> NativePlan:
    suite = production_suite({PRODUCTION_RUN: {}}, identities)
    return run_production_suite(
        tofu_context, "live", suite, (f"-var-file={TFVARS}", f"-var=image_digest={LIVE_DIGEST}")
    )


def test_tfvars_de_exemplo_nao_e_carregado_automaticamente() -> None:
    automatic = [
        path.name for path in PROD_ROOT.iterdir()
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
        f"{root}/{name}/{file}" for name in ("prod", "deployer")
        for file in (f"{name}.tfvars.json", "terraform.tfvars.json", "prod.auto.tfvars.json")
    ]

    assert git_ignored_paths([*examples, *private]) == set(private)


def test_exemplo_cobre_todas_as_variaveis_da_raiz_menos_o_digest() -> None:
    assert set(_tfvars()) == _declared_variables() - {"image_digest"}


def test_exemplo_mantem_valor_onde_o_estado_vivo_tem_valor() -> None:
    values = _tfvars()

    assert {name for name, value in values.items() if value is not None} == LIVE_VALUED
    assert {name for name, value in values.items() if value is None} == LIVE_NULL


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
    assert production_plan.statuses == {PRODUCTION_RUN: "pass"}


def test_plano_de_producao_mantem_o_conjunto_vivo_de_recursos(
    production_plan: NativePlan,
) -> None:
    plan = production_plan.plans[PRODUCTION_RUN]
    machine = next(
        item for item in _resources(plan)
        if item["address"] == "module.processing.aws_sfn_state_machine.processor[0]"
    )

    assert _addresses(plan, "module.processing.aws_ecs_task_definition.") == {
        f'module.processing.aws_ecs_task_definition.processor["{mode}"]'
        for mode in ("unit", "recovery", "audit")
    }
    assert f"{UNIT_FAMILY}:3" in machine["values"]["definition"]
    assert _addresses(plan, "module.processing.aws_s3_bucket.canary") != set()
    assert _addresses(plan, "module.schedulers.aws_scheduler_schedule") == set()
    assert {
        item["address"] for item in _resources(plan)
        if re.match(r"module\.runtime_iam\.\w+\.(static|mode|ecr|demo)_", item["address"])
    } == set()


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
        for name in ("dashboard_bucket_name", "cloudfront_distribution_id",
                     "processor_repository_uri")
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
    broken = {**_tfvars(), "canary_release_id": "nao-hexadecimal"}
    tfvars = tmp_path / "broken.tfvars.json"
    tfvars.write_text(json.dumps(broken), encoding="utf-8")
    suite = production_suite({"exemplo_invalido": {}}, identities)
    refused = run_production_suite(
        tofu_context, "broken", suite, (f"-var-file={tfvars}", f"-var=image_digest={LIVE_DIGEST}")
    )

    assert refused.result.returncode != 0
    assert any("canary_release_id" in item for item in refused.diagnostics)
