"""Contrato dos workflows de CI do billing (DynamoDB Local e E2E Stripe sandbox)."""

from __future__ import annotations

import configparser
import json
import re
from pathlib import Path
from typing import Any, cast

import pytest
import yaml

_ROOT = Path(__file__).resolve().parents[2]
_CI = _ROOT / ".github/workflows/ci.yml"
_E2E = _ROOT / ".github/workflows/stripe-billing-e2e.yml"
_PYTEST_INI = _ROOT / "pytest.ini"
_OPENAPI = _ROOT / "docs/contracts/openapi.json"

_DYNAMODB_PATHS = (
    "tests/integration/billing",
    "tests/chaos/test_stripe_projection_failures.py",
    "apps/central_api/tests/routes/test_agent_provisioning_aws.py",
    "packages/cnes_infra/tests/auth/test_control_plane_auth_coexistence.py",
    "tests/integration/gate_versions",
)
_DYNAMODB_STEP = "Run DynamoDB Local suites"
_DYNAMODB_CHECK = "Validate DynamoDB Local report"
_BILLING_ROUTES = (
    ("/api/v1/billing/accounts", "post"),
    ("/api/v1/billing/accounts/{billing_account_id}/transfer", "post"),
    ("/api/v1/billing/accounts/{billing_account_id}/tenants", "post"),
    ("/api/v1/billing/checkout", "post"),
    ("/api/v1/billing/portal", "post"),
    ("/api/v1/billing/status", "get"),
    ("/api/v1/billing/webhooks/stripe", "post"),
    ("/api/v1/admin/billing/{billing_account_id}/revoke", "post"),
)
_STRIPE_SECRETS = (
    "STRIPE_TEST_SECRET_KEY",
    "STRIPE_TEST_PRICE_ID",
)
_FORBIDDEN_SNIPPETS = ("printenv", "env |", "set -x", "cat $GITHUB_ENV")
_ARTIFACT = "stripe-billing-e2e-junit.xml"
_REPO_GUARD = "github.repository == 'VINIClUS/CnesData'"
_CLI_RELEASE = "https://github.com/stripe/stripe-cli/releases/download/v${STRIPE_CLI_VERSION}"
_CLI_STEP = "Install Stripe CLI"
_PIPE_TO_SHELL = re.compile(r"\|\s*(sudo\s+)?(ba)?sh\b")


def _load(path: Path) -> dict[str, Any]:
    return yaml.safe_load(path.read_text(encoding="utf-8"))


def _triggers(workflow: dict[Any, Any]) -> dict[str, Any]:
    return cast("dict[str, Any]", workflow.get("on", workflow.get(True)))


def _steps(job: dict[str, Any]) -> list[dict[str, Any]]:
    return job["steps"]


def _commands(job: dict[str, Any]) -> str:
    return "\n".join(step.get("run", "") for step in _steps(job))


def _step_named(job: dict[str, Any], name: str) -> dict[str, Any]:
    return next(step for step in _steps(job) if step.get("name") == name)


def _step_index(job: dict[str, Any], name: str) -> int:
    return [step.get("name") for step in _steps(job)].index(name)


def _e2e_job() -> dict[str, Any]:
    return next(iter(_load(_E2E)["jobs"].values()))


def _e2e_run_step() -> dict[str, Any]:
    return next(s for s in _steps(_e2e_job()) if "tests/e2e/billing" in s.get("run", ""))


def _runs_on_values(job: dict[str, Any]) -> list[str]:
    runs_on = job["runs-on"]
    return [runs_on] if isinstance(runs_on, str) else list(runs_on)


def _dynamodb_local_job() -> dict[str, Any]:
    return _load(_CI)["jobs"]["acceptance-matrix"]


def test_ci_roda_suites_dynamodb_local_antes_do_teardown() -> None:
    job = _dynamodb_local_job()
    step = _step_named(job, _DYNAMODB_STEP)

    assert "-m dynamodb_local" in step["run"]
    for path in _DYNAMODB_PATHS:
        assert path in step["run"]
        assert (_ROOT / path).exists()
    assert "DYNAMODB_ENDPOINT_URL" in step["env"]
    assert _step_index(job, _DYNAMODB_STEP) < _step_index(job, "Stop emulators")


def test_ci_falha_quando_suite_dynamodb_local_e_pulada() -> None:
    job = _dynamodb_local_job()
    step = _step_named(job, _DYNAMODB_CHECK)

    assert "--junitxml=dynamodb-local.xml" in _step_named(job, _DYNAMODB_STEP)["run"]
    assert "require_complete_junit" in step["run"]
    assert "dynamodb-local.xml" in step["run"]
    assert _step_index(job, _DYNAMODB_STEP) < _step_index(job, _DYNAMODB_CHECK)
    assert _step_index(job, _DYNAMODB_CHECK) < _step_index(job, "Stop emulators")


@pytest.mark.parametrize("path", [_CI, _E2E])
def test_workflows_de_billing_nao_usam_runner_self_hosted(path: Path) -> None:
    for job in _load(path)["jobs"].values():
        assert not any("self-hosted" in value for value in _runs_on_values(job))


def test_e2e_stripe_roda_so_manual_ou_agendado() -> None:
    assert set(_triggers(_load(_E2E))) == {"workflow_dispatch", "schedule"}


def test_e2e_stripe_usa_environment_sandbox() -> None:
    environment = _e2e_job()["environment"]
    name = environment["name"] if isinstance(environment, dict) else environment

    assert name == "stripe-sandbox"


def test_e2e_stripe_roda_em_runner_hospedado_e_so_no_repositorio_oficial() -> None:
    job = _e2e_job()

    assert job["runs-on"] == "ubuntu-latest"
    assert _REPO_GUARD in job["if"]


def test_e2e_stripe_tem_permissoes_minimas() -> None:
    assert _load(_E2E)["permissions"] == {"contents": "read"}


def test_e2e_stripe_executa_suite_com_segredos_do_environment() -> None:
    step = _e2e_run_step()

    assert "uv run pytest tests/e2e/billing -m stripe -v --maxfail=1" in step["run"]
    assert step["env"]["RUN_STRIPE_E2E"] == "1"
    for secret in _STRIPE_SECRETS:
        assert "${{ secrets." in step["env"][secret]


def test_e2e_stripe_publica_somente_o_junit() -> None:
    uploads = [
        step
        for step in _steps(_e2e_job())
        if str(step.get("uses", "")).startswith("actions/upload-artifact")
    ]

    assert uploads
    for step in uploads:
        assert step["with"]["path"] == _ARTIFACT


def test_e2e_stripe_nao_expoe_segredos_em_logs() -> None:
    commands = _commands(_e2e_job())

    for snippet in _FORBIDDEN_SNIPPETS:
        assert snippet not in commands


def test_pytest_ini_declara_marker_stripe() -> None:
    parser = configparser.ConfigParser()
    parser.read(_PYTEST_INI, encoding="utf-8")
    lines = parser["pytest"]["markers"].splitlines()

    assert any(line.strip().startswith("stripe:") for line in lines)


@pytest.mark.parametrize(("route", "method"), _BILLING_ROUTES)
def test_openapi_expoe_rota_de_billing(route: str, method: str) -> None:
    paths = json.loads(_OPENAPI.read_text(encoding="utf-8"))["paths"]

    assert method in paths[route]


def test_e2e_stripe_instala_cli_fixa_do_release_oficial_com_checksum() -> None:
    step = _step_named(_e2e_job(), _CLI_STEP)

    assert re.fullmatch(r"\d+\.\d+\.\d+", str(step["env"]["STRIPE_CLI_VERSION"]))
    assert _CLI_RELEASE in step["run"]
    assert "stripe-linux-checksums.txt" in step["run"]
    assert "sha256sum --check --strict" in step["run"]
    assert not _PIPE_TO_SHELL.search(step["run"])
    assert "secrets." not in str(step)


def test_e2e_stripe_instala_cli_antes_da_suite_com_entrega_assinada() -> None:
    job = _e2e_job()
    run_step = _e2e_run_step()

    assert _step_index(job, _CLI_STEP) < _step_index(job, run_step["name"])
    assert run_step["env"]["STRIPE_E2E_DELIVERY"] == "cli"


def test_e2e_stripe_deriva_segredo_do_listener_com_device_fixo_e_mascarado() -> None:
    step = _e2e_run_step()
    lines = step["run"].splitlines()
    derive = next(i for i, line in enumerate(lines) if "stripe listen --print-secret" in line)
    mask = next(i for i, line in enumerate(lines) if "::add-mask::" in line)
    export = lines.index("export STRIPE_TEST_WEBHOOK_SECRET")
    suite = next(i for i, line in enumerate(lines) if "tests/e2e/billing" in line)

    assert re.fullmatch(r"[a-z0-9-]+", step["env"]["STRIPE_DEVICE_NAME"])
    assert "STRIPE_TEST_WEBHOOK_SECRET" not in step["env"]
    assert lines[derive].startswith('STRIPE_TEST_WEBHOOK_SECRET="$(')
    assert lines[0] == "set -euo pipefail"
    assert derive < mask < export < suite
