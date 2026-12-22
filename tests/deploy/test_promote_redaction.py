"""promote.sh: o console do job sai sem o account id da AWS, em tempo real e com o status."""

from __future__ import annotations

import json
import os
import select
import shutil
import subprocess
import sys
import time
from typing import IO, TYPE_CHECKING

import pytest

from tests.deploy._ci_fakes import (
    ACCOUNT,
    DIGEST,
    ECR,
    ROOT,
    promote_env,
    release_record,
    run_script,
)

if TYPE_CHECKING:
    from pathlib import Path

PRINCIPAL = "arn:aws:sts::<aws_account>:assumed-role/cnesdata-ci/jenkins"
CLIENT_ERROR = (
    "botocore.exceptions.ClientError: An error occurred (AccessDenied) when calling the "
    "PutObject operation: User: arn:aws:sts::123456789012:assumed-role/cnesdata-ci/jenkins "
    "is not authorized to perform: s3:PutObject on resource: "
    "arn:aws:kms:us-east-2:123456789012:key/k"
)

PY_DENIED = r"""#!/usr/bin/env bash
case "$2" in
  deploy.dashboard.publish | deploy.smoke | deploy.dashboard.rollback)
    printf 'Traceback (most recent call last):\n%s\n' "$CLIENT_ERROR" >&2
    exit 1 ;;
esac
exec "$REAL_PYTHON" "$@"
"""

ISSUER = f"arn:aws:cognito-idp:us-east-2:{ACCOUNT}:userpool/us-east-2_aBcD3fGh1"
PY_GUARD = r"""#!/usr/bin/env bash
printf 'py %s\n' "$*" >> "$CALLS"
case "$2" in
  deploy.dashboard.oidc)
    printf 'dashboard_oidc=checked issuer=%s\n' "$GUARD_ISSUER"
    printf 'dashboard_oidc=detail issuer=%s\n' "$GUARD_ISSUER" >&2
    exit "$GUARD_STATUS" ;;
  deploy.dashboard.publish) exit 0 ;;
esac
exec "$REAL_PYTHON" "$@"
"""


def _python(tmp_path: Path, script: str, env: dict[str, str]) -> dict[str, str]:
    python = tmp_path / "python"
    python.write_text(script)
    python.chmod(0o755)
    (tmp_path / "out/release").mkdir(exist_ok=True)
    (tmp_path / "out/release/release.json").write_text(json.dumps(release_record()))
    return env | {"DEPLOY_PYTHON": str(python), "REAL_PYTHON": sys.executable}


def _seen_before_deadline(stream: IO[bytes], needle: bytes, seconds: float) -> bool:
    seen = b""
    deadline = time.monotonic() + seconds
    while needle not in seen:
        remaining = deadline - time.monotonic()
        if remaining <= 0 or not select.select([stream], [], [], remaining)[0]:
            return False
        chunk = os.read(stream.fileno(), 4096)
        if not chunk:
            return False
        seen += chunk
    return True


def test_log_do_crane_copy_chega_ao_console_antes_do_fim_da_copia(tmp_path: Path) -> None:
    gate = tmp_path / "copy-gate"
    env = promote_env(tmp_path, "absent") | {"CRANE_COPY_GATE": str(gate)}
    bash = shutil.which("bash")
    assert bash is not None
    with subprocess.Popen(  # noqa: S603 -- Executes the checked-in job script.
        [bash, str(ROOT / "deploy/ci/promote.sh"), "ecr"],
        cwd=ROOT,
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    ) as process:
        assert process.stderr is not None
        try:
            streamed = _seen_before_deadline(process.stderr, b"Copying from", 10.0)
        finally:
            gate.touch()
        stdout, stderr = process.communicate(timeout=60)
    assert streamed
    assert process.returncode == 0, stderr
    assert ACCOUNT.encode() not in stdout + stderr


@pytest.mark.parametrize("step", ["plan", "apply"])
def test_erro_do_tofu_sai_sem_o_account_id_com_o_status_e_a_mensagem(
    tmp_path: Path, step: str
) -> None:
    env = promote_env(tmp_path, "absent") | {f"TOFU_{step.upper()}_FAIL": "3"}
    (tmp_path / "out/tfplan").write_text("binary-plan")
    result = run_script("promote.sh", env, step)
    assert result.returncode == 3, result.stderr
    assert ACCOUNT not in result.stdout + result.stderr
    assert f"Error: AccessDenied: User: {PRINCIPAL} is not authorized" in result.stderr
    assert "arn:aws:iam::<aws_account>:role/cnesdata-prod-processor" in result.stderr


def test_acesso_negado_do_aws_cli_sai_sem_o_account_id_com_o_status(tmp_path: Path) -> None:
    env = promote_env(tmp_path, "absent") | {"AWS_DENIED": "1"}
    result = run_script("promote.sh", env, "ecr")
    assert result.returncode == 254, result.stderr
    assert ACCOUNT not in result.stdout + result.stderr
    denied = f"GetAuthorizationToken operation: User: {PRINCIPAL} is not authorized"
    assert "(AccessDeniedException) when calling the" in result.stderr
    assert denied in result.stderr


@pytest.mark.parametrize("step", ["dashboard", "smoke-release", "rollback-dashboard"])
def test_acesso_negado_do_boto3_sai_sem_o_account_id_com_o_status(
    tmp_path: Path, step: str
) -> None:
    env = _python(tmp_path, PY_DENIED, promote_env(tmp_path, "absent"))
    env["CLIENT_ERROR"] = CLIENT_ERROR
    (tmp_path / "out/dashboard-previous.json").write_text("{}")
    (tmp_path / "out/ecr.ref").write_text(f"{ECR}@{DIGEST}\n")
    result = run_script("promote.sh", env, step)
    assert result.returncode == 1, result.stderr
    assert ACCOUNT not in result.stdout + result.stderr
    denied = f"(AccessDenied) when calling the PutObject operation: User: {PRINCIPAL} is not"
    assert denied in result.stderr
    assert "arn:aws:kms:us-east-2:<aws_account>:key/k" in result.stderr


@pytest.mark.parametrize(
    ("status", "modules"),
    [(0, ["deploy.dashboard.oidc", "deploy.dashboard.publish"]), (5, ["deploy.dashboard.oidc"])],
    ids=["confere", "recusa"],
)
def test_guarda_de_oidc_roda_antes_do_publish_com_saida_redigida_e_o_status(
    tmp_path: Path, status: int, modules: list[str]
) -> None:
    env = _python(tmp_path, PY_GUARD, promote_env(tmp_path, "absent"))
    env |= {"GUARD_ISSUER": ISSUER, "GUARD_STATUS": str(status)}
    result = run_script("promote.sh", env, "dashboard")
    assert result.returncode == status, result.stderr
    assert ACCOUNT not in result.stdout + result.stderr
    redacted = "issuer=arn:aws:cognito-idp:us-east-2:<aws_account>:userpool/us-east-2_aBcD3fGh1"
    assert f"dashboard_oidc=checked {redacted}" in result.stdout
    assert f"dashboard_oidc=detail {redacted}" in result.stderr
    calls = (tmp_path / "calls").read_text().splitlines()
    assert [
        call.split()[2] for call in calls if call.startswith("py -m deploy.dashboard.")
    ] == modules
