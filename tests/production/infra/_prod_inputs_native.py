"""Plan nativo da raiz de prod com o tfvars de exemplo (conta placeholder) e o digest vivo."""

import hashlib
import json
import shutil
import subprocess
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any, NamedTuple

import pytest

from tests.production.infra._aws_mock_defaults import (
    BUCKET_REGIONAL_DOMAIN_NAME,
    MOCK_AWS_PROVIDERS,
)
from tests.production.infra._root_native_identities import (
    _override_hcl,
    preserve_root_mock_defaults,
    root_identity_seeds,
)
from tests.production.infra.conftest import TofuArtifacts, TofuContext

type Node = dict[str, Any]

PROD_ROOT = Path(__file__).resolve().parents[3] / "infra" / "opentofu" / "env" / "prod"
TFVARS = "prod.tfvars.example.json"
LIVE_CONFIG = Path(__file__).with_name("_api_runtime_config_live.json")
LIVE_DIGEST = "sha256:561d43af7126de20a5276338add4656e70c441598cb3a0b1a87f440bd15b9c4c"
ACCOUNT = "111122223333"
PREFIX = "cnesdata-prod"
POOL_ID = "us-east-2_Example00"
UNIT_FAMILY = f"arn:aws:ecs:us-east-2:{ACCOUNT}:task-definition/{PREFIX}-processor-unit"
LIVE_OVERRIDES: dict[str, Node] = {
    'module.network.aws_subnet.public["use2-az1"]': {"id": "subnet-0123456789abcdef0"},
    "module.network.aws_security_group.tasks": {"id": "sg-0123456789abcdef0"},
    "module.cognito.aws_cognito_user_pool.this": {
        "id": POOL_ID, "endpoint": f"cognito-idp.us-east-2.amazonaws.com/{POOL_ID}",
    },
    "module.processing.aws_ecs_cluster.processor": {
        "arn": f"arn:aws:ecs:us-east-2:{ACCOUNT}:cluster/{PREFIX}-processor",
    },
    'module.processing.aws_ecs_task_definition.processor["unit"]': {"arn": f"{UNIT_FAMILY}:55"},
    'module.processing.aws_ecs_task_definition.processor["recovery"]': {
        "arn": f"arn:aws:ecs:us-east-2:{ACCOUNT}:task-definition/{PREFIX}-processor-recovery:55",
    },
    'module.processing.aws_ecs_task_definition.processor["audit"]': {
        "arn": f"arn:aws:ecs:us-east-2:{ACCOUNT}:task-definition/{PREFIX}-processor-audit:55",
    },
    "module.processing.aws_dynamodb_table.canary[0]": {
        "arn": f"arn:aws:dynamodb:us-east-2:{ACCOUNT}:table/{PREFIX}-canary",
    },
    "module.processing.aws_s3_bucket.canary[0]": {
        "arn": f"arn:aws:s3:::{PREFIX}-canary", "id": f"{PREFIX}-canary",
    },
}


LIVE_CONTRACT = {"account_id": ACCOUNT, "name_prefix": PREFIX, "region": "us-east-2"}


ROLE_OVERRIDES: dict[str, str] = {
    "module.runtime_iam.aws_iam_role.canary_task[0]": "canary-task",
    "module.runtime_iam.aws_iam_role.canary_execution[0]": "canary-execution",
    "module.runtime_iam.aws_iam_role.canary_seeder[0]": "canary-seeder",
    "module.runtime_iam.aws_iam_role.canary_verifier[0]": "canary-verifier",
    "module.runtime_iam.aws_iam_role.promotion_fence_operator[0]": "promotion-fence-operator",
    "module.athena.aws_iam_role.cutoff": "athena-cutoff",
    'module.schedulers.aws_iam_role.scheduler["recovery"]': "scheduler-recovery",
    'module.schedulers.aws_iam_role.scheduler["audit"]': "scheduler-audit",
}
LIVE_OVERRIDES |= {
    address: {"arn": f"arn:aws:iam::{ACCOUNT}:role/{PREFIX}-{name}", "id": f"{PREFIX}-{name}"}
    for address, name in ROLE_OVERRIDES.items()
} | {
    "module.processor_registry.aws_ecr_repository.this": {
        "arn": f"arn:aws:ecr:us-east-2:{ACCOUNT}:repository/{PREFIX}-processor",
        "repository_url": f"{ACCOUNT}.dkr.ecr.us-east-2.amazonaws.com/{PREFIX}-processor",
    },
    "aws_cloudwatch_log_group.processor": {
        "arn": f"arn:aws:logs:us-east-2:{ACCOUNT}:log-group:/ecs/{PREFIX}-processor",
    },
}


class NativePlan(NamedTuple):
    result: subprocess.CompletedProcess[str]
    statuses: dict[str, str]
    plans: dict[str, Node]
    diagnostics: list[str]


def planned_resources(plan: Node) -> list[Node]:
    """Args: Plano JSON do tofu.
    Returns: Recursos planejados da raiz e de todos os módulos filhos.
    """
    def walk(module: Node) -> list[Node]:
        found = list(module.get("resources", []))
        for child in module.get("child_modules", []):
            found += walk(child)
        return found

    return walk(plan["planned_values"]["root_module"])


def resource_digests(plan: Node) -> dict[str, str]:
    """Args: Plano JSON do tofu.
    Returns: sha256 dos valores planejados de cada recurso, por endereço.
    """
    return {item["address"]: _values_digest(item["values"]) for item in planned_resources(plan)}


def _values_digest(values: Node) -> str:
    # The archive_file zip records file modes, so source_code_hash follows the checkout umask.
    stable = {key: value for key, value in values.items() if key != "source_code_hash"}
    return hashlib.sha256(
        json.dumps(stable, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()


def _override_blocks(overrides: Mapping[str, Node]) -> str:
    return "".join(
        f"override_resource {{\n  target = {address}\n  values = {json.dumps(values)}\n}}\n"
        for address, values in overrides.items()
    )


def _run_block(name: str, variables: Mapping[str, object]) -> str:
    assigned = "".join(f"\n    {key} = {json.dumps(value)}" for key, value in variables.items())
    return f'run "{name}" {{\n  command = plan\n  variables {{{assigned}\n  }}\n}}\n'


def production_suite(runs: Mapping[str, Mapping[str, object]], identities: str) -> str:
    """Args: Runs por nome com variáveis próprias e overrides HCL das identidades semeadas.
    Returns: Suite HCL com mocks, identidades vivas e os runs.
    """
    blocks = "".join(_run_block(name, variables) for name, variables in runs.items())
    return MOCK_AWS_PROVIDERS + identities + "\n" + _override_blocks(LIVE_OVERRIDES) + blocks


def live_identities(configuration: Node, schema: Node) -> str:
    """Args: Configuração e schema nativos da raiz.
    Returns: Overrides HCL das identidades semeadas na conta viva.
    """
    seeds = root_identity_seeds(configuration, schema, LIVE_CONTRACT)
    records = preserve_root_mock_defaults(seeds, configuration, schema, {
        "value": BUCKET_REGIONAL_DOMAIN_NAME,
        "source": "tests/production/infra/_aws_mock_defaults.py::BUCKET_REGIONAL_DOMAIN_NAME",
    })
    return _override_hcl(records)


def _events(stdout: str) -> NativePlan:
    statuses: dict[str, str] = {}
    plans: dict[str, Node] = {}
    diagnostics: list[str] = []
    for line in stdout.splitlines():
        event = json.loads(line) if line.strip() else {}
        kind = event.get("type")
        if kind == "test_run" and "status" in event["test_run"]:
            statuses[event["@testrun"]] = event["test_run"]["status"]
        elif kind == "test_plan":
            plans[event["@testrun"]] = event["test_plan"]
        elif kind == "diagnostic":
            diagnostics.append(json.dumps(event["diagnostic"]))
    return NativePlan(subprocess.CompletedProcess([], 0), statuses, plans, diagnostics)


def run_production_suite(
    tofu: tuple[str, dict[str, str]], label: str, suite: str, arguments: Sequence[str]
) -> NativePlan:
    """Args: Executável e ambiente do tofu, rótulo, suite e argumentos extras do `tofu test`.
    Returns: Status, planos e diagnósticos por run.
    """
    executable, environment = tofu
    directory = PROD_ROOT / ".terraform" / f"prod-inputs-{label}"
    shutil.rmtree(directory, ignore_errors=True)
    directory.mkdir(parents=True)
    try:
        (directory / "suite.tftest.hcl").write_text(suite, encoding="utf-8")
        result = subprocess.run(  # noqa: S603
            [executable, f"-chdir={PROD_ROOT}", "test", "-no-color", "-json", "-verbose",
             f"-test-directory=.terraform/prod-inputs-{label}", *arguments],
            check=False, capture_output=True, env=environment, text=True,
        )
    finally:
        shutil.rmtree(directory)
    parsed = _events(result.stdout)
    return parsed._replace(result=result)


PRODUCTION_RUN = "producao_com_digest_vivo"
PINNED_RUN = "producao_fixa_na_unit_viva"
PINNED_VARIABLES: Node = {
    "processor_unit_routing": "pinned",
    "processor_active_unit_task_definition_arn": f"{UNIT_FAMILY}:3",
    "processor_retained_unit_task_definition_arns": [f"{UNIT_FAMILY}:3"],
}


@pytest.fixture(name="identities", scope="session")
def fixture_identities(tofu_artifacts: TofuArtifacts) -> str:
    return live_identities(tofu_artifacts["configuration"], tofu_artifacts["schema"])


@pytest.fixture(name="production_plan", scope="session")
def fixture_production_plan(tofu_context: TofuContext, identities: str) -> NativePlan:
    suite = production_suite({PRODUCTION_RUN: {}, PINNED_RUN: PINNED_VARIABLES}, identities)
    return run_production_suite(
        tofu_context, "live", suite, (f"-var-file={TFVARS}", f"-var=image_digest={LIVE_DIGEST}")
    )
