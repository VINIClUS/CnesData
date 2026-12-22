"""Plan nativo do root env/deployer com mocks, numa cópia sem os blocos import."""

import json
import shutil
import subprocess
from pathlib import Path
from typing import Any, NamedTuple

import pytest

from tests.production.infra._prod_inputs_native import ACCOUNT
from tests.production.infra.conftest import TofuContext

type Node = dict[str, Any]

REPO_ROOT = Path(__file__).resolve().parents[3]
DEPLOYER_ROOT = REPO_ROOT / "infra/opentofu/env/deployer"
TFVARS = "deployer.tfvars.example.json"
IMPORTS = "imports.tf"
RUN = "deployer"
IAM = f"arn:aws:iam::{ACCOUNT}"
ROLE_NAME = "cnesdata-prod-promotion"
ROLE_ARN = f"{IAM}:role/{ROLE_NAME}"
API_NAME = "cnesdata-prod-api"
API_ROLE_ARN = f"{IAM}:role/{API_NAME}"
TRUST_ANCHOR = (
    f"arn:aws:rolesanywhere:us-east-2:{ACCOUNT}:trust-anchor/00000000-0000-4000-8000-000000000005"
)
EXAMPLE_IDENTITY: dict[str, str] = json.loads((DEPLOYER_ROOT / TFVARS).read_text(encoding="utf-8"))[
    "api_identity"
]
INVALID_IDENTITIES = {
    "ca_com_chave_privada": {
        "ca_certificate_pem": (
            "-----BEGIN " + "PRIVATE KEY-----\nAAAA\n-----END " + "PRIVATE KEY-----\n"
        ),
    },
    "ca_com_dois_certificados": {
        "ca_certificate_pem": EXAMPLE_IDENTITY["ca_certificate_pem"] * 2,
    },
    "next_update_fora_de_utc": {"crl_next_update": "2027-01-01T00:00:00-03:00"},
    "profile_por_arn": {"profile_id": f"arn:aws:rolesanywhere:us-east-2:{ACCOUNT}:profile/x"},
    "trust_anchor_vazio": {"trust_anchor_id": ""},
}
_OVERRIDES = {
    "aws_iam_role.promotion": ROLE_ARN,
    "aws_iam_role.api": API_ROLE_ARN,
    "aws_rolesanywhere_trust_anchor.ca": TRUST_ANCHOR,
}


def _invalid_run(name: str, change: dict[str, str]) -> str:
    identity = ", ".join(
        f"{key} = {json.dumps(value)}" for key, value in (EXAMPLE_IDENTITY | change).items()
    )
    return (
        f'run "{name}" {{\n  command = plan\n'
        f"  variables {{\n    api_identity = {{ {identity} }}\n  }}\n"
        "  expect_failures = [var.api_identity]\n}\n"
    )


_SUITE = (
    'mock_provider "aws" {\n  mock_resource "aws_iam_policy" {\n'
    f'    defaults = {{ arn = "{IAM}:policy/mocked" }}\n  }}\n}}\n'
    'mock_provider "aws" {\n  alias = "identity"\n}\n'
    + "".join(
        f'override_resource {{\n  target = {target}\n  values = {{ arn = "{arn}" }}\n}}\n'
        for target, arn in _OVERRIDES.items()
    )
    + f'run "{RUN}" {{\n  command = plan\n}}\n'
    + "".join(_invalid_run(name, change) for name, change in INVALID_IDENTITIES.items())
)


def _copy_without_imports(target: Path) -> None:
    sources = [
        *DEPLOYER_ROOT.glob("*.tf"),
        DEPLOYER_ROOT / ".terraform.lock.hcl",
        DEPLOYER_ROOT / TFVARS,
    ]
    for source in sources:
        if source.name != IMPORTS:
            shutil.copy2(source, target / source.name)


def run_tofu(
    context: TofuContext,
    root: Path,
    data_dir: Path,
    *arguments: str,
) -> subprocess.CompletedProcess[str]:
    """Args: contexto do tofu, root, TF_DATA_DIR e argumentos.
    Returns: Processo concluído, sem levantar em código de saída diferente de zero.
    """
    executable, environment = context
    return subprocess.run(  # noqa: S603
        [executable, f"-chdir={root}", *arguments],
        check=False,
        capture_output=True,
        env=environment | {"TF_DATA_DIR": str(data_dir)},
        text=True,
    )


class DeployerCopy(NamedTuple):
    root: Path
    data_dir: Path


@pytest.fixture(name="deployer_copy", scope="session")
def fixture_deployer_copy(
    tofu_context: TofuContext,
    tmp_path_factory: pytest.TempPathFactory,
) -> DeployerCopy:
    # tofu test crashes on import blocks, so the mocked copy leaves imports.tf out.
    copy = DeployerCopy(
        tmp_path_factory.mktemp("deployer-root"), tmp_path_factory.mktemp("deployer-data")
    )
    _copy_without_imports(copy.root)
    (copy.root / "tests").mkdir()
    (copy.root / "tests" / "suite.tftest.hcl").write_text(_SUITE, encoding="utf-8")
    init = run_tofu(
        tofu_context,
        copy.root,
        copy.data_dir,
        "init",
        "-backend=false",
        "-input=false",
        "-lockfile=readonly",
    )
    assert init.returncode == 0, init.stderr
    return copy


@pytest.fixture(name="deployer_events", scope="session")
def fixture_deployer_events(tofu_context: TofuContext, deployer_copy: DeployerCopy) -> list[Node]:
    result = run_tofu(
        tofu_context,
        deployer_copy.root,
        deployer_copy.data_dir,
        "test",
        "-no-color",
        "-json",
        "-verbose",
        "-test-directory=tests",
        f"-var-file={TFVARS}",
    )
    assert result.stdout.strip(), result.stderr
    return [json.loads(line) for line in result.stdout.splitlines() if line.strip()]


def run_statuses(events: list[Node]) -> dict[str, str]:
    """Args: eventos do tofu test.
    Returns: Status de cada run pelo nome.
    """
    return {
        event["test_run"]["run"]: event["test_run"]["status"]
        for event in events
        if event.get("type") == "test_run"
    }


@pytest.fixture(name="deployer_plan", scope="session")
def fixture_deployer_plan(deployer_events: list[Node]) -> Node:
    errors = [event["@message"] for event in deployer_events if event.get("@level") == "error"]
    assert run_statuses(deployer_events).get(RUN) == "pass", errors
    return next(
        event["test_plan"]
        for event in deployer_events
        if event.get("type") == "test_plan" and event.get("@testrun") == RUN
    )
